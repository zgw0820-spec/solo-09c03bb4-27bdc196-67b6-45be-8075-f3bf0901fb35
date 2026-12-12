#!/usr/bin/env python3
"""Generate the pprof fixture corpus for the differential workbench.

Outputs (default: <repo>/fixtures):
  legal-recursive-inline.pb.gz      deep recursion + multi-level inline frames
  demo-baseline.pb.gz / demo-target.pb.gz  cross-package diff pair (different
                                    local ids/ordering; identical normalized stacks)
  legal-32m.pb.gz                   ~32 MiB decompressed, sample-heavy (memory probe)
  bad-*.gz / bad-*.pb.gz            every malformed class from the spec
  manifest.json                     expected status code per fixture + demo oracle

Stdlib only.  Run:  python3 scripts/make_fixtures.py [--out DIR]
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
DEFAULT_OUT = REPO / "fixtures"

METRIC_TYPE = "samples"
METRIC_UNIT = "count"
CPU_TYPE = "cpu"
CPU_UNIT = "nanoseconds"


# ---------------------------------------------------------------------------
# Minimal protobuf builders
# ---------------------------------------------------------------------------

def varint(value: int) -> bytes:
    if value < 0:
        value &= (1 << 64) - 1
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def tag(field_no: int, wire: int) -> bytes:
    return varint((field_no << 3) | wire)


def f_var(field_no: int, value: int) -> bytes:
    return tag(field_no, 0) + varint(value)


def f_msg(field_no: int, payload: bytes) -> bytes:
    return tag(field_no, 2) + varint(len(payload)) + payload


def f_str(field_no: int, text: str | bytes) -> bytes:
    if isinstance(text, str):
        text = text.encode("utf-8")
    return f_msg(field_no, text)


class ProfileBuilder:
    """Build a Profile with an interned string table (first entry is "")."""

    def __init__(self):
        self.strings: list[str] = [""]
        self._idx = {"": 0}
        self.sample_types: list[tuple[str, str]] = []
        self.functions: list[tuple[int, str, str, int]] = []  # id,name,file,start
        self.locations: list[tuple[int, list[tuple[int, int]]]] = []
        self.samples: list[tuple[list[int], list[int]]] = []

    def s(self, text: str) -> int:
        if text not in self._idx:
            self._idx[text] = len(self.strings)
            self.strings.append(text)
        return self._idx[text]

    def add_sample_type(self, type_: str, unit: str) -> "ProfileBuilder":
        self.sample_types.append((type_, unit))
        self.s(type_)
        self.s(unit)
        return self

    def add_function(self, fid: int, name: str, file: str, start_line: int = 0):
        self.functions.append((fid, name, file, start_line))
        self.s(name)
        self.s(file)
        return fid

    def add_location(self, lid: int, lines: list[tuple[int, int]]):
        self.locations.append((lid, lines))
        return lid

    def add_sample(self, loc_ids: list[int], values: list[int]):
        self.samples.append((loc_ids, values))
        return self

    def build(self) -> bytes:
        out = bytearray()
        for t, u in self.sample_types:
            payload = f_var(1, self.s(t)) + f_var(2, self.s(u))
            out += f_msg(1, payload)
        for loc_ids, values in self.samples:
            payload = bytearray()
            for lid in loc_ids:
                payload += f_var(1, lid)
            for v in values:
                payload += f_var(2, v)
            out += f_msg(2, bytes(payload))
        for lid, lines in self.locations:
            payload = bytearray(f_var(1, lid))
            for fid, line in lines:
                line_payload = f_var(1, fid) + f_var(2, line)
                payload += f_msg(4, line_payload)
            out += f_msg(4, bytes(payload))
        for fid, name, fname, start in self.functions:
            payload = (f_var(1, fid) + f_var(2, self.s(name))
                       + f_var(4, self.s(fname)))
            if start:
                payload += f_var(5, start)
            out += f_msg(5, payload)
        for s in self.strings:
            out += f_str(6, s)
        return bytes(out)

    def write_gz(self, path: Path, compresslevel: int = 6, mtime: int = 0):
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "wb") as raw:
            gz = gzip.GzipFile(filename="", mode="wb", fileobj=raw,
                               compresslevel=compresslevel, mtime=mtime)
            gz.write(self.build())
            gz.close()
        return path


def write_gzip_bytes(path: Path, data: bytes, compresslevel: int = 6,
                     mtime: int = 0) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "wb") as raw:
        gz = gzip.GzipFile(filename="", mode="wb", fileobj=raw,
                           compresslevel=compresslevel, mtime=mtime)
        gz.write(data)
        gz.close()
    return path


def write_raw_gzip(path: Path, raw_gz_bytes: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw_gz_bytes)
    return path


# ---------------------------------------------------------------------------
# Scenario definitions (shared oracle for the self-test)
# ---------------------------------------------------------------------------

# Frame identity: (name, file, line).  Recursion repeats the same frame;
# the inline location carries several ordered Line records.
F_MAIN = ("main", "/app/main.go")
F_PARSE = ("parse", "/app/parse.go")
F_LEX = ("lex", "/app/lex.go")
F_HANDLE = ("handle", "/app/handler.go")
F_ADD = ("add", "/app/math.go")
F_MUL = ("mul", "/app/math.go")


def demo_baseline() -> tuple[ProfileBuilder, dict]:
    """Baseline side. Local ids are small/sequential."""
    b = ProfileBuilder()
    b.add_sample_type(METRIC_TYPE, METRIC_UNIT)
    b.add_sample_type(CPU_TYPE, CPU_UNIT)

    f_main = b.add_function(1, *F_MAIN, start_line=1)
    f_parse = b.add_function(2, *F_PARSE, start_line=5)
    f_handle = b.add_function(3, *F_HANDLE, start_line=30)
    f_add = b.add_function(4, *F_ADD, start_line=1)

    # Recursive stack R: leaf parse:30 -> parse:25 -> parse:25 (self-cycle).
    l_r_leaf = b.add_location(10, [(f_parse, 30)])
    l_r_mid = b.add_location(11, [(f_parse, 25)])
    l_r_root = b.add_location(12, [(f_parse, 25)])
    # Inline stack I: one Location with innermost add:7 then handle:40.
    l_inline = b.add_location(20, [(f_add, 7), (f_handle, 40)])
    # Plain main stack N.
    l_main = b.add_location(30, [(f_main, 10)])
    # Handle at a different call line H.
    l_handle55 = b.add_location(40, [(f_handle, 55)])

    b.add_sample([l_r_leaf, l_r_mid, l_r_root], [100, 100_000])
    b.add_sample([l_inline], [50, 50_000])
    b.add_sample([l_main], [200, 200_000])
    b.add_sample([l_handle55], [30, 30_000])

    expected = {
        "metric": {"type": METRIC_TYPE, "unit": METRIC_UNIT},
        "baseline_rows": {
            "parse": {"flat": 100, "cum": 100},
            "add": {"flat": 50, "cum": 50},
            "main": {"flat": 200, "cum": 200},
            "handle": {"flat": 30, "cum": 80},
        },
        "stacks": {
            "R": {"chain": [(F_PARSE[0], F_PARSE[1], 30),
                            (F_PARSE[0], F_PARSE[1], 25),
                            (F_PARSE[0], F_PARSE[1], 25)], "value": 100},
            "I": {"chain": [(F_ADD[0], F_ADD[1], 7),
                            (F_HANDLE[0], F_HANDLE[1], 40)], "value": 50},
            "N": {"chain": [(F_MAIN[0], F_MAIN[1], 10)], "value": 200},
            "H": {"chain": [(F_HANDLE[0], F_HANDLE[1], 55)], "value": 30},
        },
    }
    return b, expected


def demo_target() -> tuple[ProfileBuilder, dict]:
    """Target side. Deliberately different local ids and string order only
    differs by appended strings; normalized stacks must fold with baseline."""
    b = ProfileBuilder()
    # Add an extra unrelated string early? String table order is controlled by
    # intern order; keep same metric pair but introduce a new file/function
    # (lex) used by the new stack J.
    b.add_sample_type(METRIC_TYPE, METRIC_UNIT)
    b.add_sample_type(CPU_TYPE, CPU_UNIT)

    # Local ids start at 500 and are shuffled relative to baseline.
    f_lex = b.add_function(501, *F_LEX, start_line=2)
    f_handle = b.add_function(502, *F_HANDLE, start_line=30)
    f_add = b.add_function(503, *F_ADD, start_line=1)
    f_parse = b.add_function(504, *F_PARSE, start_line=5)
    f_main = b.add_function(505, *F_MAIN, start_line=1)

    # Same normalized R chain, different location ids and split locations.
    l_r_root = b.add_location(600, [(f_parse, 25)])
    l_r_mid = b.add_location(601, [(f_parse, 25)])
    l_r_leaf = b.add_location(602, [(f_parse, 30)])
    # Same inline I chain but the inline lines are split across two locations
    # in leaf->root order: add:7 (leaf loc), then handle:40 (outer loc).
    l_add = b.add_location(610, [(f_add, 7)])
    l_handle_inl = b.add_location(611, [(f_handle, 40)])
    l_main = b.add_location(620, [(f_main, 10)])
    l_handle55 = b.add_location(630, [(f_handle, 55)])
    l_lex = b.add_location(640, [(f_lex, 12)])

    b.add_sample([l_r_leaf, l_r_mid, l_r_root], [160, 160_000])
    b.add_sample([l_add, l_handle_inl], [40, 40_000])
    b.add_sample([l_main], [260, 260_000])
    b.add_sample([l_handle55], [10, 10_000])
    b.add_sample([l_lex], [70, 70_000])

    expected = {
        "metric": {"type": METRIC_TYPE, "unit": METRIC_UNIT},
        "target_rows": {
            "parse": {"flat": 160, "cum": 160},
            "add": {"flat": 40, "cum": 40},
            "main": {"flat": 260, "cum": 260},
            "handle": {"flat": 10, "cum": 50},
            "lex": {"flat": 70, "cum": 70},
        },
        "diff_rows": {  # target - baseline, count metric
            "parse": {"flat_diff": 60, "cum_diff": 60},
            "main": {"flat_diff": 60, "cum_diff": 60},
            "lex": {"flat_diff": 70, "cum_diff": 70},
            "add": {"flat_diff": -10, "cum_diff": -10},
            "handle": {"flat_diff": -20, "cum_diff": -30},
        },
        "export_net_stacks": {
            "R": 60, "I": -10, "N": 60, "H": -20, "J": 70,
        },
    }
    return b, expected


def legal_feature_pkg() -> ProfileBuilder:
    """Single legal package showcasing deep recursion + 3-level inline."""
    b = ProfileBuilder()
    b.add_sample_type(METRIC_TYPE, METRIC_UNIT)
    f_main = b.add_function(1, *F_MAIN)
    f_parse = b.add_function(2, *F_PARSE)
    f_handle = b.add_function(3, *F_HANDLE)
    f_add = b.add_function(4, *F_ADD)
    f_mul = b.add_function(5, *F_MUL)

    # Recursion depth 4: chain parse:40 -> parse:25 x3.
    locs = []
    locs.append(b.add_location(1, [(f_parse, 40)]))
    for k in range(2, 5):
        locs.append(b.add_location(k, [(f_parse, 25)]))
    b.add_sample(locs, [77])

    # Three-level inline in one Location: mul:9 <- add:7 <- handle:40.
    b.add_location(10, [(f_mul, 9), (f_add, 7), (f_handle, 40)])
    b.add_sample([10], [42])

    # Plain.
    b.add_location(20, [(f_main, 10)])
    b.add_sample([20], [5])
    return b


# ---------------------------------------------------------------------------
# Malformed fixtures (raw protobuf where needed)
# ---------------------------------------------------------------------------

def _base_valid_profile_bytes() -> bytes:
    b, _ = demo_baseline()
    return b.build()


def make_bad_fixtures(out: Path, manifest: list[dict]) -> None:
    def add(name, kind, code, desc):
        manifest.append({"name": name, "kind": kind, "expect_code": code,
                         "description": desc})

    # --- bad gzip family -------------------------------------------------
    p = out / "bad-gzip-notgzip.gz"
    p.write_bytes(b"this is definitely not a gzip stream\n" * 4)
    add(p.name, "bad", "BAD_GZIP", "缺少 gzip 魔数的纯文本")

    good = gzip.compress(_base_valid_profile_bytes(), compresslevel=6, mtime=0)
    p = out / "bad-gzip-truncated.gz"
    # Keep the complete deflate payload but cut part of the gzip trailer.
    p.write_bytes(good[: max(1, len(good) - 3)])
    add(p.name, "bad", "BAD_GZIP", "gzip 尾部被截断（断尾压缩流）")

    p = out / "bad-gzip-corrupt.gz"
    corrupt = bytearray(good)
    corrupt[-8] ^= 0xFF  # corrupt CRC32 of the gzip trailer
    p.write_bytes(bytes(corrupt))
    add(p.name, "bad", "BAD_GZIP", "gzip CRC 校验失败（压缩错因）")

    # --- decompression limit --------------------------------------------
    p = out / "bad-decompress-limit.pb.gz"
    big = f_str(6, b"") + f_str(6, b"A" * (33 * 1024 * 1024 + 1024))
    write_gzip_bytes(p, big, compresslevel=1)
    add(p.name, "bad", "DECOMPRESS_TOO_LARGE", "解压体积超过 32MiB 上限")

    # --- varint errors --------------------------------------------------
    p = out / "bad-varint-long.pb.gz"
    raw = b"\x08" + b"\x80" * 10 + b"\x01"  # 11-byte varint
    write_gzip_bytes(p, raw)
    add(p.name, "bad", "VARINT_TOO_LONG", "varint 超过 10 字节")

    p = out / "bad-varint-truncated.pb.gz"
    raw = b"\x08\x80\x80\x80\x80"  # varint still continuation at EOF
    write_gzip_bytes(p, raw)
    add(p.name, "bad", "VARINT_TRUNCATED", "断尾 varint")

    # --- submessage crossing parent bound -------------------------------
    p = out / "bad-submsg-overflow.pb.gz"
    # Profile.location field(4,wt2), parent length 10; inside, Location.line
    # field(4,wt2) declares length 20 which escapes the 10-byte parent.
    raw = bytes([0x22, 0x0A, 0x22, 0x14]) + b"\x00" * 8
    assert len(raw) == 12
    write_gzip_bytes(p, raw)
    add(p.name, "bad", "SUBMSG_OVERFLOW", "子消息长度越过父消息边界")

    # --- bad line wire types --------------------------------------------
    p = out / "bad-line-wiretype.pb.gz"
    # Location len=3 payload: field 4 (line) with wire type 0 -> varint.
    raw = bytes([0x22, 0x03, 0x20, 0x01])
    write_gzip_bytes(p, raw)
    add(p.name, "bad", "BAD_LINE_TYPE", "Location.line 使用了错误的 wire 类型")

    p = out / "bad-line-function-wiretype.pb.gz"
    line_payload = bytes([0x0A, 0x02, 0x08, 0x01])  # Line.function_id wt2
    loc_payload = f_msg(4, line_payload)
    raw = f_msg(4, loc_payload)
    write_gzip_bytes(p, raw)
    add(p.name, "bad", "BAD_LINE_TYPE", "Line.function_id 使用长度限定类型")

    # --- UTF-8 / string table -------------------------------------------
    p = out / "bad-utf8.pb.gz"
    raw = f_str(6, b"") + f_str(6, b"\xff\xfe\x80")
    write_gzip_bytes(p, raw)
    add(p.name, "bad", "NON_UTF8", "串表含非 UTF-8 字节")

    p = out / "bad-string-first.pb.gz"
    raw = f_str(6, "not-the-empty-first")
    write_gzip_bytes(p, raw)
    add(p.name, "bad", "STRING_FIRST_NOT_EMPTY", "串表首项不是空串")

    # --- zero / duplicate ids -------------------------------------------
    b = ProfileBuilder()
    b.add_sample_type(METRIC_TYPE, METRIC_UNIT)
    b.add_function(0, "zero_id_fn", "/app/z.go")  # id=0
    p = out / "bad-id-zero-function.pb.gz"
    b.write_gz(p)
    add(p.name, "bad", "BAD_ID", "Function id 为 0")

    b = ProfileBuilder()
    b.add_sample_type(METRIC_TYPE, METRIC_UNIT)
    b.add_function(1, "dup_a", "/app/a.go")
    b.add_function(1, "dup_b", "/app/b.go")
    p = out / "bad-id-dup-function.pb.gz"
    b.write_gz(p)
    add(p.name, "bad", "BAD_ID", "Function id 重复")

    b = ProfileBuilder()
    b.add_sample_type(METRIC_TYPE, METRIC_UNIT)
    fid = b.add_function(1, "f", "/app/f.go")
    b.add_location(1, [(fid, 1)])
    b.add_location(1, [(fid, 2)])  # duplicate location id
    p = out / "bad-id-dup-location.pb.gz"
    b.write_gz(p)
    add(p.name, "bad", "BAD_ID", "Location id 重复")

    # --- dangling references --------------------------------------------
    b = ProfileBuilder()
    b.add_sample_type(METRIC_TYPE, METRIC_UNIT)
    fid = b.add_function(1, "f", "/app/f.go")
    b.add_location(1, [(fid, 1)])
    b.add_sample([999], [1])
    p = out / "bad-dangling-location-ref.pb.gz"
    b.write_gz(p)
    add(p.name, "bad", "DANGLING_REF", "Sample 引用不存在的 Location")

    b = ProfileBuilder()
    b.add_sample_type(METRIC_TYPE, METRIC_UNIT)
    b.add_location(1, [(42, 1)])  # function 42 missing
    b.add_sample([1], [1])
    p = out / "bad-dangling-function-ref.pb.gz"
    b.write_gz(p)
    add(p.name, "bad", "DANGLING_REF", "Line 引用不存在的 Function")

    # --- empty stack / dimension mismatch -------------------------------
    b = ProfileBuilder()
    b.add_sample_type(METRIC_TYPE, METRIC_UNIT)
    b.add_sample([], [5])
    p = out / "bad-empty-stack.pb.gz"
    b.write_gz(p)
    add(p.name, "bad", "EMPTY_STACK", "Sample 没有任何 location")

    b = ProfileBuilder()
    b.add_sample_type(METRIC_TYPE, METRIC_UNIT)
    b.add_sample_type(CPU_TYPE, CPU_UNIT)
    fid = b.add_function(1, "f", "/app/f.go")
    b.add_location(1, [(fid, 1)])
    b.add_sample([1], [5])  # two sample types but one value
    p = out / "bad-value-dim.pb.gz"
    b.write_gz(p)
    add(p.name, "bad", "VALUE_DIM_MISMATCH", "Sample 值维数与 sample_type 不符")

    # --- truncated length-delimited field inside a complete gzip ---------
    good_profile = ProfileBuilder()
    good_profile.add_sample_type(METRIC_TYPE, METRIC_UNIT)
    fid = good_profile.add_function(1, "f", "/app/f.go")
    good_profile.add_location(1, [(fid, 1)])
    good_profile.add_sample([1], [1])
    full = good_profile.build()
    p = out / "bad-truncated-field.pb.gz"
    write_gzip_bytes(p, full[: len(full) - 7])  # gzip itself complete
    add(p.name, "bad", "TRUNCATED_FIELD", "protobuf 长度字段超出实际数据")


def make_legal_fixtures(out: Path, manifest: list[dict], oracle: dict) -> None:
    b, base_exp = demo_baseline()
    p = out / "demo-baseline.pb.gz"
    b.write_gz(p)
    manifest.append({"name": p.name, "kind": "legal", "expect_code": None,
                     "description": "差分基线包（递归+内联+普通栈，双样本类型）",
                     "role": "baseline"})

    t, target_exp = demo_target()
    p = out / "demo-target.pb.gz"
    t.write_gz(p)
    manifest.append({"name": p.name, "kind": "legal", "expect_code": None,
                     "description": "差分目标包（本地编号不同，归一后同栈）",
                     "role": "target"})

    p = out / "legal-recursive-inline.pb.gz"
    legal_feature_pkg().write_gz(p)
    manifest.append({"name": p.name, "kind": "legal", "expect_code": None,
                     "description": "合法包：4 层递归与 3 级内联帧"})

    oracle["baseline"] = base_exp
    oracle["target"] = target_exp


def make_memory_fixture(out: Path, manifest: list[dict]) -> Path:
    """~32 MiB decompressed, sample-heavy with a small shared table set."""
    target = 32 * 1024 * 1024 - 2048  # stay just under the inclusive cap
    b = ProfileBuilder()
    b.add_sample_type(METRIC_TYPE, METRIC_UNIT)
    # Small function/location pool (64 frames).
    for i in range(64):
        fid = 1000 + i
        name = f"fn_{i:04d}_somewhat_long_function_name"
        fname = f"/src/pkg_{i % 8}/file_{i:04d}.go"
        b.add_function(fid, name, fname, start_line=i + 1)
        b.add_location(2000 + i, [(fid, 10 + (i % 40))])

    # Emit samples directly into a bytearray to avoid builder list overhead.
    head = b.build()  # tables + sample type (no samples yet)
    # b.build() also serializes its (empty) sample list; reconstruct: easier
    # to append raw sample fields to head? head already contains all sections
    # in order sample_type,samples(later empty),locations,functions,strings.
    # We need samples BEFORE locations per canonical order, but our parser is
    # order-independent, so appending sample fields at the end is fine.
    buf = bytearray(head)
    sample_i = 0
    while len(buf) < target:
        lid = 2000 + (sample_i % 64)
        value = (sample_i % 97) + 1
        payload = f_var(1, lid) + f_var(2, value)
        buf += f_msg(2, payload)
        sample_i += 1
    path = out / "legal-32m.pb.gz"
    write_gzip_bytes(path, bytes(buf), compresslevel=6)
    manifest.append({"name": path.name, "kind": "legal", "expect_code": None,
                     "description": f"约 32MiB 解压样本密集包（{sample_i} 样本），"
                                     "用于内存增幅 <24MiB 核验",
                     "decompressed_bytes": len(buf), "samples": sample_i})
    return path


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(DEFAULT_OUT))
    args = ap.parse_args(argv)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    manifest: list[dict] = []
    oracle: dict = {"metric": {"type": METRIC_TYPE, "unit": METRIC_UNIT}}
    make_legal_fixtures(out, manifest, oracle)
    make_bad_fixtures(out, manifest)
    mem_path = make_memory_fixture(out, manifest)

    (out / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    (out / "demo-expected.json").write_text(
        json.dumps(oracle, ensure_ascii=False, indent=2), encoding="utf-8")

    total = sum(p.stat().st_size for p in out.iterdir() if p.is_file())
    print(f"fixtures written to {out} ({len(manifest)} entries, "
          f"{total/1024/1024:.1f} MiB on disk)")
    print(f"memory fixture: {mem_path.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
