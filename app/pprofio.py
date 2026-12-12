"""Strict, streaming, two-pass parser/validator for the pprof Profile subset.

Supported subset (task spec):
  * sample_type (repeated ValueType: type/unit are string-table indices)
  * sample (location_id list + value vector; dimension must match sample_type)
  * location (id, ordered line frames)
  * line (function_id + line)
  * function (id, name index, filename index)
  * string_table (first entry must be "", every entry strict UTF-8)

Everything else (mapping, labels, comments, ...) is skipped on the wire.

Memory design (32 MiB decompressed packages, <24 MiB incremental RSS):
  * IO is buffered (64 KiB) and gzip is streamed from a spooled file.
  * Pass 1 reads only the reference tables (strings / sample types /
    functions / locations) and validates them.
  * Pass 2 re-streams the file and hands every Sample to ``on_sample`` as a
    resolved ordered frame chain; the caller aggregates immediately.  No
    per-sample arrays or object trees are retained here.

Enforced failures carry a decompressed byte ``offset``; gzip/zlib failures
carry ``compression`` with the underlying cause.
"""

from __future__ import annotations

import gzip
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO, Callable, Iterator, Optional

MAX_DECOMPRESSED = 32 * 1024 * 1024  # 32 MiB, inclusive
MAX_VARINT_BYTES = 10
READ_CHUNK = 1 << 16

# Stable error codes surfaced by the HTTP API / UI / self-test.
BAD_GZIP = "BAD_GZIP"
DECOMPRESS_TOO_LARGE = "DECOMPRESS_TOO_LARGE"
VARINT_TOO_LONG = "VARINT_TOO_LONG"
VARINT_TRUNCATED = "VARINT_TRUNCATED"
SUBMSG_OVERFLOW = "SUBMSG_OVERFLOW"
TRUNCATED_FIELD = "TRUNCATED_FIELD"
BAD_WIRE_TYPE = "BAD_WIRE_TYPE"
BAD_LINE_TYPE = "BAD_LINE_TYPE"
NON_UTF8 = "NON_UTF8"
STRING_FIRST_NOT_EMPTY = "STRING_FIRST_NOT_EMPTY"
BAD_ID = "BAD_ID"
DANGLING_REF = "DANGLING_REF"
EMPTY_STACK = "EMPTY_STACK"
VALUE_DIM_MISMATCH = "VALUE_DIM_MISMATCH"
NO_SAMPLE_TYPE = "NO_SAMPLE_TYPE"
BAD_FUNCTION = "BAD_FUNCTION"
BAD_LOCATION = "BAD_LOCATION"
UNSUPPORTED_WIRE = "UNSUPPORTED_WIRE"


class PprofError(Exception):
    def __init__(self, code: str, message: str, offset: int | None = None,
                 compression: str | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.offset = offset
        self.compression = compression

    def to_dict(self) -> dict:
        d = {"code": self.code, "message": self.message}
        if self.offset is not None:
            d["offset"] = self.offset
        if self.compression is not None:
            d["compression"] = self.compression
        return d


# ---------------------------------------------------------------------------
# Varint / wire helpers
# ---------------------------------------------------------------------------

def encode_varint(value: int) -> bytes:
    if value < 0:
        value &= (1 << 64) - 1
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def decode_varints(data: bytes) -> Iterator[int]:
    i, n = 0, len(data)
    while i < n:
        result, shift = 0, 0
        for _ in range(MAX_VARINT_BYTES + 1):
            if i >= n:
                raise PprofError(VARINT_TRUNCATED, "内部栈键 varint 断尾", offset=i)
            byte = data[i]
            i += 1
            result |= (byte & 0x7F) << shift
            if not (byte & 0x80):
                yield result
                break
            shift += 7
        else:
            raise PprofError(VARINT_TOO_LONG, "内部栈键 varint 过长", offset=i)


def signed64(u: int) -> int:
    return u - (1 << 64) if u >= (1 << 63) else u


# ---------------------------------------------------------------------------
# Buffered counting reader with decompression cap
# ---------------------------------------------------------------------------

class ProtoReader:
    """Buffered binary reader. ``pos`` = decompressed bytes handed out."""

    def __init__(self, raw: BinaryIO, limit: int = MAX_DECOMPRESSED):
        self.raw = raw
        self.limit = limit
        self.pos = 0
        self._produced = 0
        self._buf = b""
        self._bi = 0
        self._eof = False

    def _refill(self) -> bool:
        if self._bi < len(self._buf):
            return True
        if self._eof:
            return False
        try:
            chunk = self.raw.read(READ_CHUNK)
        except (gzip.BadGzipFile, EOFError, zlib.error, OSError) as exc:
            raise PprofError(
                BAD_GZIP, f"gzip 压缩流读取失败：{exc}",
                offset=self.pos, compression=f"{type(exc).__name__}: {exc}") from exc
        if not chunk:
            self._eof = True
            self._buf = b""
            self._bi = 0
            return False
        self._produced += len(chunk)
        if self._produced > self.limit:
            raise PprofError(
                DECOMPRESS_TOO_LARGE,
                f"解压后数据超过 32 MiB 上限：已产生 {self._produced} 字节",
                offset=self.limit)
        self._buf = chunk
        self._bi = 0
        return True

    def read(self, n: int = -1) -> bytes:
        if n is None or n < 0:
            n = len(self._buf) - self._bi + (1 << 20)
        out = bytearray()
        while len(out) < n:
            if self._bi >= len(self._buf):
                if not self._refill():
                    break
            take = min(n - len(out), len(self._buf) - self._bi)
            out.extend(self._buf[self._bi:self._bi + take])
            self._bi += take
            self.pos += take
        return bytes(out)

    def byte(self) -> Optional[int]:
        """Read one byte directly from the buffer (hot varint path)."""
        if self._bi >= len(self._buf):
            if not self._refill():
                return None
        b = self._buf[self._bi]
        self._bi += 1
        self.pos += 1
        return b

    def discard(self, n: int) -> None:
        """Advance ``n`` bytes without copying (skipping payloads)."""
        while n > 0:
            avail = len(self._buf) - self._bi
            if avail <= 0:
                if not self._refill():
                    raise PprofError(TRUNCATED_FIELD,
                                     f"跳过 {n} 字节时流在偏移 {self.pos} 处结束",
                                     offset=self.pos)
                avail = len(self._buf) - self._bi
            take = min(n, avail)
            self._bi += take
            self.pos += take
            n -= take


class BoundedReader:
    """Window limited to absolute decompressed range [start, end)."""

    def __init__(self, base: ProtoReader, start: int, length: int):
        self.base = base
        self.start = start
        self.end = start + length
        self.pos = start

    def byte(self) -> Optional[int]:
        if self.pos >= self.end:
            return None
        b = self.base.byte()
        if b is None:
            return None
        self.pos += 1
        return b

    def read(self, n: int = -1) -> bytes:
        if self.pos >= self.end:
            return b""
        if n is None or n < 0:
            n = self.end - self.pos
        n = min(n, self.end - self.pos)
        data = self.base.read(n)
        if not data:
            return b""
        self.pos += len(data)
        return data


def read_exact(r, n: int, code: str = TRUNCATED_FIELD) -> bytes:
    chunks: list[bytes] = []
    remaining = n
    while remaining > 0:
        chunk = r.read(remaining)
        if not chunk:
            raise PprofError(
                code,
                f"字段声明 {n} 字节但流在偏移 {getattr(r, 'pos', None)} 处提前结束"
                f"（还缺 {remaining} 字节）",
                offset=getattr(r, "pos", None))
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def read_varint(r) -> int:
    result, shift, start = 0, 0, r.pos
    for i in range(MAX_VARINT_BYTES + 1):
        byte = r.byte()
        if byte is None:
            raise PprofError(VARINT_TRUNCATED,
                             f"varint 断尾：偏移 {start} 处的 varint 遇到流末尾",
                             offset=r.pos)
        if i >= MAX_VARINT_BYTES:
            raise PprofError(VARINT_TOO_LONG,
                             f"varint 超过 {MAX_VARINT_BYTES} 字节上限（起始偏移 {start}）",
                             offset=r.pos)
        result |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return result
        shift += 7
    raise PprofError(VARINT_TOO_LONG, "varint 过长", offset=r.pos)


def read_tag(r: ProtoReader) -> Optional[int]:
    """Read a tag varint at the current position; None at clean EOF."""
    first = r.byte()
    if first is None:
        return None
    result = first & 0x7F
    if not (first & 0x80):
        return result
    shift = 7
    for i in range(MAX_VARINT_BYTES):
        byte = r.byte()
        if byte is None:
            raise PprofError(VARINT_TRUNCATED, "tag varint 断尾", offset=r.pos)
        if i == MAX_VARINT_BYTES - 1 and (byte & 0x80):
            raise PprofError(VARINT_TOO_LONG, "tag varint 超过 10 字节", offset=r.pos)
        result |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return result
        shift += 7
    raise PprofError(VARINT_TOO_LONG, "tag varint 过长", offset=r.pos)


def skip_field(r, wire: int, field_no: int) -> None:
    if wire == 0:
        read_varint(r)
    elif wire == 1:
        read_exact(r, 8)
    elif wire == 2:
        read_exact(r, read_varint(r))
    elif wire == 5:
        read_exact(r, 4)
    elif wire == 3:
        depth = 1
        while depth:
            tag = read_varint(r)
            w, fno = tag & 7, tag >> 3
            if w == 3:
                depth += 1
            elif w == 4:
                depth -= 1
                if depth == 0 and fno != field_no:
                    raise PprofError(BAD_WIRE_TYPE,
                                     f"group 结束字段号 {fno} 与起始 {field_no} 不匹配",
                                     offset=r.pos)
            else:
                skip_field(r, w, fno)
    elif wire == 4:
        raise PprofError(BAD_WIRE_TYPE, "遇到没有起始的 group 结束标签", offset=r.pos)
    else:
        raise PprofError(UNSUPPORTED_WIRE, f"不支持的 wire 类型 {wire}", offset=r.pos)


# ---------------------------------------------------------------------------
# Resolved reference tables (pass 1 output)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Frame:
    name: str
    file: str
    line: int


@dataclass
class FunctionRec:
    id: int
    name: str
    file: str
    offset: int


@dataclass
class TableIndex:
    source_name: str
    strings: list[bytes]
    sample_types: list[tuple[str, str]]                 # resolved (type, unit)
    sample_type_indices: list[tuple[int, int]]
    functions: dict[int, FunctionRec]
    location_frames: dict[int, list[Frame]]            # loc id -> ordered frames
    location_offsets: dict[int, int]
    function_count: int
    location_count: int
    string_count: int


SampleSink = Callable[[list[Frame], list[int], int], None]


# ---------------------------------------------------------------------------
# Structural sub-message parsing (wire-level only)
# ---------------------------------------------------------------------------

def _struct_sample_type(r: BoundedReader, offset: int):
    ti = ui = None
    while r.pos < r.end:
        tag = read_varint(r)
        fno, wire = tag >> 3, tag & 7
        if fno == 1 and wire == 0:
            ti = read_varint(r)
        elif fno == 2 and wire == 0:
            ui = read_varint(r)
        else:
            skip_field(r, wire, fno)
    if ti is None or ui is None:
        raise PprofError(BAD_WIRE_TYPE, "sample_type(ValueType) 缺少 type 或 unit 索引",
                         offset=offset)
    return offset, ti, ui


def _struct_function(r: BoundedReader, offset: int):
    fn_id = name_idx = file_idx = None
    while r.pos < r.end:
        tag = read_varint(r)
        fno, wire = tag >> 3, tag & 7
        if fno == 1 and wire == 0:
            fn_id = read_varint(r)
        elif fno == 2 and wire == 0:
            name_idx = read_varint(r)
        elif fno == 3 and wire == 0:
            read_varint(r)
        elif fno == 4 and wire == 0:
            file_idx = read_varint(r)
        elif fno == 5 and wire == 0:
            read_varint(r)
        else:
            skip_field(r, wire, fno)
    return offset, fn_id, name_idx, file_idx


def _struct_line(r: BoundedReader, loc_offset: int) -> tuple[int, int]:
    fn_ref = line_val = None
    while r.pos < r.end:
        tag = read_varint(r)
        fno, wire = tag >> 3, tag & 7
        if fno == 1:
            if wire != 0:
                raise PprofError(BAD_LINE_TYPE,
                                 f"Line.function_id 必须是 varint(wire=0)，实际 wire={wire}",
                                 offset=r.pos)
            fn_ref = read_varint(r)
        elif fno == 2:
            if wire != 0:
                raise PprofError(BAD_LINE_TYPE,
                                 f"Line.line 必须是 varint(wire=0)，实际 wire={wire}（坏线型）",
                                 offset=r.pos)
            line_val = signed64(read_varint(r))
        elif fno == 3:
            if wire != 0:
                raise PprofError(BAD_LINE_TYPE, "Line.column 必须是 varint", offset=r.pos)
            read_varint(r)
        else:
            skip_field(r, wire, fno)
    if fn_ref is None or line_val is None:
        raise PprofError(BAD_LINE_TYPE, "Line 缺少 function_id 或 line 字段",
                         offset=loc_offset)
    return fn_ref, line_val


def _struct_location(r: BoundedReader, offset: int):
    loc_id = None
    lines: list[tuple[int, int]] = []
    while r.pos < r.end:
        tag = read_varint(r)
        fno, wire = tag >> 3, tag & 7
        if fno == 1 and wire == 0:
            loc_id = read_varint(r)
        elif fno == 2 and wire == 0:
            read_varint(r)
        elif fno == 4:
            if wire != 2:
                raise PprofError(
                    BAD_LINE_TYPE,
                    f"Location.line 必须是长度限定子消息(wire=2)，实际 wire={wire}（坏线型）",
                    offset=r.pos)
            length = read_varint(r)
            child_start = r.pos
            if child_start + length > r.end:
                raise PprofError(
                    SUBMSG_OVERFLOW,
                    f"Location(line) 子消息声明长度 {length} 越过 Location 父边界"
                    f"（父结束 {r.end}，子结束 {child_start + length}）",
                    offset=child_start)
            child = BoundedReader(r.base, child_start, length)
            lines.append(_struct_line(child, offset))
            r.pos = child.end
        else:
            skip_field(r, wire, fno)
    return offset, loc_id, lines


def _struct_sample(r: BoundedReader, offset: int):
    loc_ids: list[int] = []
    values: list[int] = []
    while r.pos < r.end:
        tag = read_varint(r)
        fno, wire = tag >> 3, tag & 7
        if fno == 1 and wire == 0:
            loc_ids.append(read_varint(r))
        elif fno == 2 and wire == 0:
            values.append(signed64(read_varint(r)))
        elif fno == 3 and wire == 2:
            read_exact(r, read_varint(r))  # labels skipped
        else:
            skip_field(r, wire, fno)
    return offset, loc_ids, values


# ---------------------------------------------------------------------------
# Fast bytes-cursor parser for the hot Sample path (bulk payload read)
# ---------------------------------------------------------------------------

class _BytesCursor:
    __slots__ = ("data", "i", "base")

    def __init__(self, data: bytes, base: int):
        self.data = data
        self.i = 0
        self.base = base

    def varint(self) -> int:
        data = self.data
        n = len(data)
        result = 0
        shift = 0
        start = self.i
        for idx in range(MAX_VARINT_BYTES + 1):
            if self.i >= n:
                raise PprofError(VARINT_TRUNCATED,
                                 f"varint 断尾：样本负载偏移 {self.base + start}",
                                 offset=self.base + start)
            byte = data[self.i]
            self.i += 1
            if idx >= MAX_VARINT_BYTES:
                raise PprofError(VARINT_TOO_LONG,
                                 f"varint 超过 10 字节（样本负载偏移 {self.base + start}）",
                                 offset=self.base + self.i)
            result |= (byte & 0x7F) << shift
            if not (byte & 0x80):
                return result
            shift += 7
        raise PprofError(VARINT_TOO_LONG, "varint 过长", offset=self.base + self.i)

    def skip(self, wire: int, fno: int) -> None:
        data = self.data
        n = len(data)
        if wire == 0:
            self.varint()
        elif wire == 1:
            if self.i + 8 > n:
                raise PprofError(TRUNCATED_FIELD, "fixed64 字段截断",
                                 offset=self.base + self.i)
            self.i += 8
        elif wire == 5:
            if self.i + 4 > n:
                raise PprofError(TRUNCATED_FIELD, "fixed32 字段截断",
                                 offset=self.base + self.i)
            self.i += 4
        elif wire == 2:
            length = self.varint()
            if self.i + length > n:
                raise PprofError(SUBMSG_OVERFLOW,
                                 f"长度限定字段声明 {length} 字节越过样本负载边界",
                                 offset=self.base + self.i)
            self.i += length
        elif wire == 3:
            depth = 1
            while depth:
                tag = self.varint()
                w, f = tag & 7, tag >> 3
                if w == 3:
                    depth += 1
                elif w == 4:
                    depth -= 1
                    if depth == 0 and f != fno:
                        raise PprofError(BAD_WIRE_TYPE, "group 结束字段不匹配",
                                         offset=self.base + self.i)
                else:
                    self.skip(w, f)
        else:
            raise PprofError(UNSUPPORTED_WIRE, f"不支持的 wire 类型 {wire}",
                             offset=self.base + self.i)


def _parse_sample_bytes(payload: bytes, payload_base: int, offset: int):
    """Parse a complete Sample payload from bytes (hot path)."""
    cur = _BytesCursor(payload, payload_base)
    loc_ids: list[int] = []
    values: list[int] = []
    while cur.i < len(payload):
        tag = cur.varint()
        fno, wire = tag >> 3, tag & 7
        if fno == 1 and wire == 0:
            loc_ids.append(cur.varint())
        elif fno == 2 and wire == 0:
            values.append(signed64(cur.varint()))
        else:
            cur.skip(wire, fno)
    return offset, loc_ids, values


def _deliver_sample(tables: TableIndex, sink: SampleSink, offset: int,
                    loc_ids: list[int], values: list[int], n_cols: int) -> None:
    if not loc_ids:
        raise PprofError(EMPTY_STACK,
                         "存在空栈 Sample（location_id 列表为空）", offset=offset)
    chain: list[Frame] = []
    for lid in loc_ids:
        if lid == 0 or lid not in tables.location_frames:
            raise PprofError(DANGLING_REF,
                             f"Sample 引用了不存在的 Location id={lid}", offset=offset)
        chain.extend(tables.location_frames[lid])
    if len(values) != n_cols:
        raise PprofError(
            VALUE_DIM_MISMATCH,
            f"Sample 值维数 {len(values)} 与 sample_type 数量 {n_cols} 不一致",
            offset=offset)
    sink(chain, values, offset)


# ---------------------------------------------------------------------------
# gzip opening
# ---------------------------------------------------------------------------

def open_gzip(path: str | Path):
    """Return (raw_file, gzip_file); validate magic. Caller closes both."""
    path = Path(path)
    try:
        raw = path.open("rb")
    except OSError as exc:
        raise PprofError(BAD_GZIP, f"无法打开文件 {path}: {exc}",
                         compression=str(exc)) from exc
    magic = raw.read(2)
    if magic != b"\x1f\x8b":
        raw.close()
        raise PprofError(BAD_GZIP,
                         "文件不是 gzip 流：缺少 1f 8b 魔数", offset=0,
                         compression=f"unexpected magic {magic!r}")
    raw.seek(0)
    try:
        gz = gzip.GzipFile(fileobj=raw, mode="rb")
        # Force header parse now so header errors surface with the file.
        gz.read(0)
    except (gzip.BadGzipFile, EOFError, zlib.error, OSError) as exc:
        raw.close()
        raise PprofError(BAD_GZIP, f"gzip 头解析失败：{exc}",
                         compression=f"{type(exc).__name__}: {exc}") from exc
    return raw, gz


# ---------------------------------------------------------------------------
# Pass 1: reference tables + structural validation of non-sample records
# ---------------------------------------------------------------------------

def _pass_tables(path: Path, source_name: str) -> TableIndex:
    raw, gz = open_gzip(path)
    try:
        pr = ProtoReader(gz)
        strings: list[bytes] = []
        string_offsets: list[int] = []
        raw_st: list[tuple] = []
        raw_fn: list[tuple] = []
        raw_loc: list[tuple] = []

        while True:
            tag = read_tag(pr)
            if tag is None:
                break
            fno, wire = tag >> 3, tag & 7
            tag_offset = pr.pos - 1

            if fno == 6 and wire == 2:
                length = read_varint(pr)
                s_off = pr.pos
                data = read_exact(pr, length)
                try:
                    data.decode("utf-8")
                except UnicodeDecodeError as exc:
                    raise PprofError(NON_UTF8,
                                     f"串表第 {len(strings)} 项不是合法 UTF-8：{exc}",
                                     offset=s_off) from exc
                strings.append(data)
                string_offsets.append(s_off)
            elif fno == 1 and wire == 2:
                length = read_varint(pr)
                start = pr.pos
                raw_st.append(_struct_sample_type(
                    BoundedReader(pr, start, length), tag_offset))
            elif fno == 5 and wire == 2:
                length = read_varint(pr)
                start = pr.pos
                raw_fn.append(_struct_function(
                    BoundedReader(pr, start, length), tag_offset))
            elif fno == 4 and wire == 2:
                length = read_varint(pr)
                start = pr.pos
                raw_loc.append(_struct_location(
                    BoundedReader(pr, start, length), tag_offset))
            elif fno == 2 and wire == 2:
                length = read_varint(pr)  # samples skipped in pass 1
                pr.discard(length)
            elif fno == 3 and wire == 2:
                read_exact(pr, read_varint(pr))  # mappings
            elif fno == 11 and wire == 2:
                read_exact(pr, read_varint(pr))  # period_type
            else:
                skip_field(pr, wire, fno)
    finally:
        gz.close()
        raw.close()

    return _build_tables(source_name, strings, string_offsets,
                         raw_st, raw_fn, raw_loc)


def _build_tables(source_name, strings, string_offsets,
                  raw_st, raw_fn, raw_loc) -> TableIndex:
    if not strings:
        raise PprofError(STRING_FIRST_NOT_EMPTY,
                         "串表为空：标准 pprof 串表必须包含首项空字符串", offset=0)
    if strings[0] != b"":
        raise PprofError(
            STRING_FIRST_NOT_EMPTY,
            f"串表首项必须是空字符串，实际前 40 字节为 {strings[0][:40]!r}",
            offset=string_offsets[0] if string_offsets else 0)
    if not raw_st:
        raise PprofError(NO_SAMPLE_TYPE, "Profile 缺少 sample_type（限样本类型）", offset=0)

    st_indices: list[tuple[int, int]] = []
    st_pairs: list[tuple[str, str]] = []
    for offset, ti, ui in raw_st:
        if ti >= len(strings) or ui >= len(strings):
            raise PprofError(DANGLING_REF,
                             f"sample_type 引用越界串表索引 type={ti} unit={ui}"
                             f"（串表 {len(strings)} 项）", offset=offset)
        st_indices.append((ti, ui))
        st_pairs.append((strings[ti].decode("utf-8"), strings[ui].decode("utf-8")))

    functions: dict[int, FunctionRec] = {}
    for offset, fn_id, name_idx, file_idx in raw_fn:
        if fn_id is None:
            raise PprofError(BAD_ID, "Function 缺少 id 字段", offset=offset)
        if fn_id == 0:
            raise PprofError(BAD_ID, "存在 id=0 的 Function（ID 必须非零）", offset=offset)
        if fn_id in functions:
            raise PprofError(BAD_ID, f"Function id 重复：{fn_id}", offset=offset)
        if name_idx is None or file_idx is None:
            raise PprofError(BAD_FUNCTION,
                             f"Function id={fn_id} 必须同时包含 name(字段2) 与 "
                             f"filename(字段4) 的串表索引", offset=offset)
        if name_idx >= len(strings) or file_idx >= len(strings):
            raise PprofError(DANGLING_REF,
                             f"Function id={fn_id} 引用越界串表索引 "
                             f"name={name_idx} file={file_idx}", offset=offset)
        name = strings[name_idx].decode("utf-8")
        fname = strings[file_idx].decode("utf-8")
        if not name:
            raise PprofError(BAD_FUNCTION, f"Function id={fn_id} 的函数名为空", offset=offset)
        if not fname:
            raise PprofError(BAD_FUNCTION, f"Function id={fn_id} 的文件名为空", offset=offset)
        functions[fn_id] = FunctionRec(fn_id, name, fname, offset)

    location_frames: dict[int, list[Frame]] = {}
    location_offsets: dict[int, int] = {}
    for offset, loc_id, lines in raw_loc:
        if loc_id is None:
            raise PprofError(BAD_ID, "Location 缺少 id 字段", offset=offset)
        if loc_id == 0:
            raise PprofError(BAD_ID, "存在 id=0 的 Location（ID 必须非零）", offset=offset)
        if loc_id in location_frames:
            raise PprofError(BAD_ID, f"Location id 重复：{loc_id}", offset=offset)
        if not lines:
            raise PprofError(BAD_LOCATION,
                             f"Location id={loc_id} 不含任何行帧（要求含行帧的位置）",
                             offset=offset)
        frames: list[Frame] = []
        for fn_ref, line_val in lines:
            if fn_ref is None or fn_ref == 0 or fn_ref not in functions:
                raise PprofError(
                    DANGLING_REF,
                    f"Location id={loc_id} 的行帧引用了不存在的 Function id={fn_ref}",
                    offset=offset)
            fn = functions[fn_ref]
            frames.append(Frame(fn.name, fn.file, line_val))
        location_frames[loc_id] = frames
        location_offsets[loc_id] = offset

    return TableIndex(
        source_name=source_name, strings=strings,
        sample_types=st_pairs, sample_type_indices=st_indices,
        functions=functions, location_frames=location_frames,
        location_offsets=location_offsets,
        function_count=len(functions), location_count=len(location_frames),
        string_count=len(strings))


# ---------------------------------------------------------------------------
# Pass 2: stream samples into the sink with full semantic validation
# ---------------------------------------------------------------------------

def _pass_samples(path: Path, tables: TableIndex, sink: SampleSink) -> int:
    raw, gz = open_gzip(path)
    n_samples = 0
    try:
        pr = ProtoReader(gz)
        n_cols = len(tables.sample_types)
        while True:
            tag = read_tag(pr)
            if tag is None:
                break
            fno, wire = tag >> 3, tag & 7
            tag_offset = pr.pos - 1

            if fno == 2 and wire == 2:
                length = read_varint(pr)
                payload_base = pr.pos
                if length <= 1 << 20:
                    payload = read_exact(pr, length)
                    offset, loc_ids, values = _parse_sample_bytes(
                        payload, payload_base, tag_offset)
                else:
                    child = BoundedReader(pr, payload_base, length)
                    offset, loc_ids, values = _struct_sample(child, tag_offset)
                    pr.pos = child.end
                _deliver_sample(tables, sink, offset, loc_ids, values, n_cols)
                n_samples += 1
            else:
                # Consume/skip every other top-level field structurally.
                if wire == 2:
                    read_exact(pr, read_varint(pr))
                else:
                    skip_field(pr, wire, fno)
    finally:
        gz.close()
        raw.close()
    return n_samples


def read_tables(path: str | Path) -> TableIndex:
    """Pass 1 only: parse and validate string/type/function/location tables."""
    p = Path(path)
    return _pass_tables(p, p.name)


def scan_samples(path: str | Path, tables: TableIndex, sink: SampleSink) -> int:
    """Pass 2: validate samples and stream resolved chains to ``sink``."""
    return _pass_samples(Path(path), tables, sink)


def scan_file(path: str | Path, sink: SampleSink | None = None) -> tuple[TableIndex, int]:
    """Validate and scan a .pb.gz file (both passes).

    Returns ``(tables, sample_count)``.  With no sink, samples are still
    fully validated (and gzip integrity is checked).
    """
    p = Path(path)
    tables = _pass_tables(p, p.name)
    n = _pass_samples(p, tables, sink or (lambda chain, values, offset: None))
    return tables, n
