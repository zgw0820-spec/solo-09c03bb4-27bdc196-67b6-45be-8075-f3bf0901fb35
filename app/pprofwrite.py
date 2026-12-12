"""Stream a minimal, legal pprof Profile encoding (target - baseline).

The exported profile contains exactly the supported subset:
  * one sample_type (the session-locked type/unit),
  * one Sample per normalized folded stack whose net value != 0,
  * one Location per such stack carrying the ordered line frames,
  * one Function per distinct (name, file) frame identity,
  * a string table whose first entry is "" and only referenced strings.

All-zero net stacks are dropped by the engine before this writer runs, and
no unreferenced table entries are emitted.  Serialization is incremental
(small per-message bytearrays), so export memory stays flat.
"""

from __future__ import annotations

import gzip
from typing import BinaryIO

from .engine import DiffSnapshot
from .pprofio import encode_varint

INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1


def _tag(field_no: int, wire: int) -> bytes:
    return encode_varint((field_no << 3) | wire)


def _varint_field(field_no: int, value: int) -> bytes:
    return _tag(field_no, 0) + encode_varint(value)


def _msg_field(field_no: int, payload: bytes) -> bytes:
    return _tag(field_no, 2) + encode_varint(len(payload)) + payload


class _StringTable:
    def __init__(self):
        self.strings: list[str] = [""]
        self.index: dict[str, int] = {"": 0}

    def intern(self, s: str) -> int:
        idx = self.index.get(s)
        if idx is None and s not in self.index:
            idx = len(self.strings)
            self.index[s] = idx
            self.strings.append(s)
        return self.index[s]


def build_tables(snap: DiffSnapshot):
    """Build output string/function/location/sample structures."""
    if snap.metric is None:
        raise ValueError("快照没有锁定样本类型，无法导出")
    st = _StringTable()
    type_idx = st.intern(snap.metric["type"])
    unit_idx = st.intern(snap.metric["unit"])

    func_id_by_key: dict[tuple[str, str], int] = {}
    functions: list[tuple[int, int, int]] = []  # (out_id, name_idx, file_idx)
    locations: list[tuple[int, list[tuple[int, int]]]] = []  # (loc_id, [(fn_out_id,line)])
    samples: list[tuple[int, int]] = []  # (loc_id, net_value)

    for loc_num, es in enumerate(snap.export_stacks, start=1):
        line_refs: list[tuple[int, int]] = []
        for name, fname, line in es.frames:
            key = (name, fname)
            fid = func_id_by_key.get(key)
            if fid is None and key not in func_id_by_key:
                fid = len(functions) + 1
                func_id_by_key[key] = fid
                functions.append((fid, st.intern(name), st.intern(fname)))
            line_refs.append((fid, line))
        locations.append((loc_num, line_refs))
        if not (INT64_MIN <= es.value <= INT64_MAX):
            raise ValueError(
                f"导出差值 {es.value} 超出 int64 范围，无法编码为合法 pprof 值")
        samples.append((loc_num, es.value))

    return st, type_idx, unit_idx, functions, locations, samples


def write_profile_raw(snap: DiffSnapshot, out: BinaryIO) -> None:
    """Write the uncompressed Profile protobuf to ``out``."""
    st, type_idx, unit_idx, functions, locations, samples = build_tables(snap)

    # 1) sample_type { type=idx, unit=idx }
    vt = _varint_field(1, type_idx) + _varint_field(2, unit_idx)
    out.write(_msg_field(1, vt))

    # 2) samples { location_id=[lid], value=[net] }
    for lid, value in samples:
        payload = _varint_field(1, lid) + _varint_field(2, value)
        out.write(_msg_field(2, payload))

    # 4) locations { id, line[] { function_id, line } }
    for lid, line_refs in locations:
        loc_payload = _varint_field(1, lid)
        for fid, line in line_refs:
            line_payload = _varint_field(1, fid) + _varint_field(2, line)
            loc_payload += _msg_field(4, line_payload)
        out.write(_msg_field(4, loc_payload))

    # 5) functions { id, name, filename }
    for fid, name_idx, file_idx in functions:
        fn_payload = (_varint_field(1, fid)
                      + _varint_field(2, name_idx)
                      + _varint_field(4, file_idx))
        out.write(_msg_field(5, fn_payload))

    # 6) string_table (first entry is the mandatory empty string)
    for s in st.strings:
        out.write(_msg_field(6, s.encode("utf-8")))


def write_diff_gzip(snap: DiffSnapshot, out: BinaryIO,
                    compresslevel: int = 6) -> None:
    """Stream a gzip-compressed minimal diff Profile to ``out``."""
    gz = gzip.GzipFile(filename="", mode="wb", fileobj=out,
                       compresslevel=compresslevel, mtime=0)
    try:
        write_profile_raw(snap, gz)
        gz.flush()
    finally:
        gz.close()
