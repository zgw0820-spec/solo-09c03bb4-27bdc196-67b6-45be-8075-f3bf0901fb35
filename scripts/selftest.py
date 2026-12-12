#!/usr/bin/env python3
"""End-to-end self-test for the pprof differential workbench.

Covers:
  1. every fixture (legal + all malformed classes) at the parser level,
  2. hand-computed flat/cum oracle incl. recursion dedup & inline frames,
  3. HTTP API: sessions, raw upload, lock consistency, assign/withdraw,
  4. every bad fixture over HTTP -> 422 with offset/compression, session
     state (package list + diff rows) unchanged,
  5. streaming export -> re-import through HTTP -> identical diff,
  6. slow chunked download while add/remove mutations run concurrently,
  7. 32 MiB package import RSS growth < 24 MiB (fresh subprocess probe).

Run:  python3 scripts/selftest.py [--skip-memory]
"""

from __future__ import annotations

import gzip
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

from app import engine, pprofio  # noqa: E402
from app.server import build_server  # noqa: E402
import make_fixtures as mf  # noqa: E402

FX = REPO / "fixtures"
TESTRUN = REPO / "testrun"
TESTRUN.mkdir(exist_ok=True)

FAILURES: list[str] = []
CHECKS = 0


def check(cond: bool, label: str, detail: str = "") -> None:
    global CHECKS
    CHECKS += 1
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {label}" + (f" — {detail}" if detail and not cond else ""))
    if not cond:
        FAILURES.append(f"{label} {detail}")


# ---------------------------------------------------------------- HTTP helpers

class Client:
    def __init__(self, base: str):
        self.base = base

    def req(self, method: str, path: str, body: bytes | dict | None = None,
            headers: dict | None = None, timeout: int = 60):
        data = None
        hdrs = dict(headers or {})
        if isinstance(body, dict):
            data = json.dumps(body).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        elif isinstance(body, bytes):
            data = body
        r = urllib.request.Request(self.base + path, data=data, method=method, headers=hdrs)
        try:
            with urllib.request.urlopen(r, timeout=timeout) as resp:
                return resp.status, resp.read(), dict(resp.headers)
        except urllib.error.HTTPError as e:
            return e.code, e.read(), dict(e.headers)

    def json(self, method, path, body=None):
        st, raw, _ = self.req(method, path, body)
        try:
            return st, json.loads(raw.decode("utf-8"))
        except Exception:
            return st, {"_raw": raw[:500].decode("utf-8", "replace")}

    def upload(self, sid: str, path: Path, filename: str | None = None):
        data = path.read_bytes()
        name = filename or path.name
        return self.req("POST",
                        f"/api/sessions/{sid}/packages?filename={urllib.parse.quote(name)}",
                        body=data, headers={"Content-Type": "application/gzip"},
                        timeout=180)


import urllib.parse  # noqa: E402


# ---------------------------------------------------------------- main tests

def ensure_fixtures() -> dict:
    if not (FX / "manifest.json").is_file():
        print("== generating fixtures ==")
        mf.main([])
    return json.loads((FX / "manifest.json").read_text("utf-8"))


def test_parser_fixtures(manifest: list[dict]) -> None:
    print("== 1. parser fixture classification ==")
    for m in manifest:
        p = FX / m["name"]
        try:
            tables, n = pprofio.scan_file(p)
            code = None
            extra = f"samples={n}"
        except pprofio.PprofError as e:
            code = e.code
            extra = f"off={e.offset} comp={e.compression}"
        exp = m["expect_code"]
        if exp:
            check(code == exp, f"{m['name']} -> {exp}", f"got {code} ({extra})")
            if code == "BAD_GZIP":
                # re-run to inspect the error payload fields
                try:
                    pprofio.scan_file(p)
                except pprofio.PprofError as e:
                    check(bool(e.compression), f"{m['name']} reports compression cause")
            else:
                try:
                    pprofio.scan_file(p)
                except pprofio.PprofError as e:
                    check(e.offset is not None, f"{m['name']} carries decompressed offset")
        else:
            check(code is None, f"{m['name']} accepted as legal", f"got {code} ({extra})")


def test_engine_oracle() -> None:
    print("== 2. engine oracle (recursion / inline / cross-package) ==")
    oracle = json.loads((FX / "demo-expected.json").read_text("utf-8"))
    s = engine.STORE.create()
    pb = engine.import_package(s, "demo-baseline", str(FX / "demo-baseline.pb.gz"))
    pt = engine.import_package(s, "demo-target", str(FX / "demo-target.pb.gz"))
    snap = engine.assign_package(s, pb.pid, "baseline", oracle["metric"])
    snap = engine.assign_package(s, pt.pid, "target", oracle["metric"])
    rows = {r["name"]: r for r in snap.rows}

    for name, e in oracle["baseline"]["baseline_rows"].items():
        r = rows[name]
        check((r["flat_baseline"], r["cum_baseline"]) == (e["flat"], e["cum"]),
              f"baseline {name} flat/cum", f"got {r['flat_baseline']}/{r['cum_baseline']} want {e}")
    for name, e in oracle["target"]["target_rows"].items():
        r = rows[name]
        check((r["flat_target"], r["cum_target"]) == (e["flat"], e["cum"]),
              f"target {name} flat/cum", f"got {r['flat_target']}/{r['cum_target']} want {e}")
    for name, e in oracle["target"]["diff_rows"].items():
        r = rows[name]
        check((r["flat_diff"], r["cum_diff"]) == (e["flat_diff"], e["cum_diff"]),
              f"diff {name}", f"got {r['flat_diff']}/{r['cum_diff']} want {e}")
    # Recursion must not multiply cum: parse chain has 3 frames all parse.
    check(rows["parse"]["cum_baseline"] == 100, "recursive parse cum counted once per sample",
          str(rows["parse"]["cum_baseline"]))
    # Inline: add is leaf flat; handle receives cum from the inline sample.
    check(rows["add"]["flat_baseline"] == 50 and rows["add"]["cum_baseline"] == 50,
          "inline leaf function = first line of leaf location")
    check(rows["handle"]["cum_baseline"] == 80, "inline outer + separate handle stack cum merged",
          str(rows["handle"]["cum_baseline"]))
    check(snap.stats["export_stacks"] == 5, "five nonzero net stacks exported",
          str(snap.stats["export_stacks"]))

    # Standalone legal recursive+inline package against empty baseline.
    s2 = engine.STORE.create()
    pf = engine.import_package(s2, "legal-recursive-inline",
                               str(FX / "legal-recursive-inline.pb.gz"))
    snap2 = engine.assign_package(s2, pf.pid, "target", {"type": "samples", "unit": "count"})
    r2 = {r["name"]: r for r in snap2.rows}
    check(r2["parse"]["cum_target"] == 77 and r2["parse"]["flat_target"] == 77,
          "4-level recursion cum not amplified (77)", str(r2["parse"]))
    check(r2["mul"]["flat_target"] == 42 and r2["add"]["cum_target"] == 42
          and r2["handle"]["cum_target"] == 42,
          "3-level inline frames each receive sample once", str({k: r2[k] for k in ("mul", "add", "handle")}))
    return oracle


def test_http_and_api(cli: Client, manifest: list[dict], oracle: dict) -> str:
    print("== 3. HTTP API happy path ==")
    st, h = cli.json("GET", "/api/health")
    check(st == 200 and h.get("ok") is True, "health endpoint")

    st, created = cli.json("POST", "/api/sessions")
    check(st == 201 and bool(created.get("id")), "create session", str(created)[:200])
    sid = created["id"]

    st, raw, _ = cli.req("GET", "/")
    check(st == 200 and b"pprof" in raw and b"app.js" in raw, "UI index served")
    st, raw, _ = cli.req("GET", "/app.js")
    check(st == 200 and b"addEventListener" in raw, "app.js served")
    st, raw, _ = cli.req("GET", "/styles.css")
    check(st == 200 and b"diff-table" in raw, "styles.css served")
    st, fxlist = cli.json("GET", "/api/fixtures")
    check(st == 200 and len(fxlist.get("fixtures", [])) >= 20, "fixture manifest API",
          str(len(fxlist.get("fixtures", []))))

    st, raw, _ = cli.upload(sid, FX / "demo-baseline.pb.gz")
    resp = json.loads(raw.decode("utf-8"))
    check(st == 201 and resp.get("package", {}).get("samples") == 4,
          "upload demo-baseline", f"{st} {str(resp)[:200]}")
    base_pid = resp["package"]["pid"]
    st, raw, _ = cli.upload(sid, FX / "demo-target.pb.gz")
    resp = json.loads(raw.decode("utf-8"))
    check(st == 201 and resp.get("package", {}).get("samples") == 5,
          "upload demo-target", f"{st} {str(resp)[:200]}")
    tgt_pid = resp["package"]["pid"]

    # First assignment without metric -> 400.
    st, err = cli.json("POST", f"/api/sessions/{sid}/assign",
                       {"pid": base_pid, "group": "baseline"})
    check(st == 400 and err["error"]["code"] == "METRIC_REQUIRED",
          "first assignment requires metric", str(err)[:200])

    st, resp = cli.json("POST", f"/api/sessions/{sid}/assign",
                        {"pid": base_pid, "group": "baseline", "metric": oracle["metric"]})
    check(st == 200, "assign baseline with locked metric", str(resp)[:200])
    st, resp = cli.json("POST", f"/api/sessions/{sid}/assign",
                        {"pid": tgt_pid, "group": "target", "metric": oracle["metric"]})
    check(st == 200, "assign target", str(resp)[:200])

    # Lock mismatch attempts.
    heap_path = TESTRUN / "heap-only.pb.gz"
    hb = mf.ProfileBuilder()
    hb.add_sample_type("heap", "bytes")
    hf = hb.add_function(1, "alloc", "/app/heap.go")
    hb.add_location(1, [(hf, 9)])
    hb.add_sample([1], [1234])
    mf.write_gzip_bytes(heap_path, hb.build())
    st, raw, _ = cli.upload(sid, heap_path)
    resp = json.loads(raw.decode("utf-8"))
    check(st == 201, "upload different-metric legal package", f"{st} {str(resp)[:160]}")
    heap_pid = resp["package"]["pid"]
    st, err = cli.json("POST", f"/api/sessions/{sid}/assign",
                       {"pid": heap_pid, "group": "baseline"})
    check(st == 409 and err["error"]["code"] == "METRIC_NOT_IN_PACKAGE",
          "locked metric rejects inconsistent unit/type (409)", str(err)[:200])
    st, err = cli.json("POST", f"/api/sessions/{sid}/assign",
                       {"pid": heap_pid, "group": "target",
                        "metric": {"type": "heap", "unit": "bytes"}})
    check(st == 409 and err["error"]["code"] == "METRIC_LOCKED",
          "cannot switch locked metric (409)", str(err)[:200])
    st, sstate = cli.json("GET", f"/api/sessions/{sid}")
    heap_pkg = next(p for p in sstate["packages"] if p["pid"] == heap_pid)
    check(heap_pkg["assigned"] is None, "rejected package stays unassigned (state unchanged)")

    # Diff over HTTP matches oracle.
    st, d = cli.json("GET", f"/api/sessions/{sid}/diff")
    check(st == 200 and d["metric"] == oracle["metric"], "diff endpoint metric")
    rows = {r["name"]: r for r in d["rows"]}
    for name, e in oracle["target"]["diff_rows"].items():
        r = rows[name]
        check((r["flat_diff"], r["cum_diff"]) == (e["flat_diff"], e["cum_diff"]),
              f"HTTP diff {name}", f"{r['flat_diff']}/{r['cum_diff']}")

    # Unknown session -> 404.
    st, _ = cli.json("GET", "/api/sessions/deadbeef")
    check(st == 404, "unknown session 404")
    return sid, base_pid, tgt_pid


def test_bad_uploads_http(cli: Client, sid: str, manifest: list[dict]) -> None:
    print("== 4. malformed fixtures over HTTP: rejection + invariant ==")
    st, before = cli.json("GET", f"/api/sessions/{sid}")
    n_pkgs_before = len(before["packages"])
    _, diff_before, _ = cli.req("GET", f"/api/sessions/{sid}/diff")

    bad = [m for m in manifest if m["kind"] == "bad"]
    for m in bad:
        st, raw, _ = cli.upload(sid, FX / m["name"])
        try:
            err = json.loads(raw.decode("utf-8"))["error"]
        except Exception:
            err = {"code": f"HTTP_{st}", "message": raw[:120].decode("replace")}
        check(st == 422 and err.get("code") == m["expect_code"],
              f"HTTP reject {m['name']} -> {m['expect_code']}",
              f"status={st} code={err.get('code')} msg={err.get('message','')[:80]}")
        if m["expect_code"] == "BAD_GZIP":
            check(bool(err.get("compression")), f"{m['name']} error carries compression cause")
        else:
            check(err.get("offset") is not None, f"{m['name']} error carries decompressed offset",
                  str(err))

    st, after = cli.json("GET", f"/api/sessions/{sid}")
    check(len(after["packages"]) == n_pkgs_before,
          "no package added after all bad uploads (session state unchanged)",
          f"{n_pkgs_before} -> {len(after['packages'])}")
    _, diff_after, _ = cli.req("GET", f"/api/sessions/{sid}/diff")
    check(diff_before == diff_after, "diff snapshot byte-identical after bad uploads")


def dechunk(body: bytes) -> bytes:
    out = bytearray()
    i = 0
    while i < len(body):
        j = body.find(b"\r\n", i)
        if j < 0:
            break
        size = int(body[i:j].split(b";", 1)[0].strip() or b"0", 16)
        i = j + 2
        if size == 0:
            break
        out.extend(body[i:i + size])
        i += size + 2
    return bytes(out)


def test_export_roundtrip(cli: Client, sid: str, oracle: dict) -> None:
    print("== 5. streaming export + re-import consistency ==")
    st, raw, headers = cli.req("GET", f"/api/sessions/{sid}/export", timeout=60)
    check(st == 200, "export HTTP 200", f"status={st}")
    check(headers.get("Content-Type", "").startswith("application/gzip"),
          "export content-type gzip", str(headers.get("Content-Type")))
    check("chunked" in (headers.get("Transfer-Encoding") or "").lower(),
          "export uses chunked streaming encoding", str(headers.get("Transfer-Encoding")))
    # urllib/http.client already removes HTTP chunk framing; ``raw`` is the
    # exact gzip stream produced by the server.
    body = raw
    try:
        gz = gzip.decompress(body)
    except Exception as exc:
        check(False, "export body is valid gzip", str(exc))
        return
    exported = TESTRUN / "selftest-export.pb.gz"
    exported.write_bytes(body)
    tables, n = pprofio.scan_file(exported)
    check(n == 5 and len(tables.sample_types) == 1
          and tables.sample_types[0] == (oracle["metric"]["type"], oracle["metric"]["unit"]),
          "export contains exactly 5 nonzero net stacks + locked metric",
          f"n={n} types={tables.sample_types}")

    # Re-import through the HTTP API into a fresh session and compare diffs.
    st, created = cli.json("POST", "/api/sessions")
    sid2 = created["id"]
    st, raw, _ = cli.upload(sid2, exported)
    resp = json.loads(raw.decode("utf-8"))
    check(st == 201, "re-import exported .pb.gz", f"{st} {str(resp)[:200]}")
    pid = resp["package"]["pid"]
    st, resp = cli.json("POST", f"/api/sessions/{sid2}/assign",
                       {"pid": pid, "group": "target", "metric": oracle["metric"]})
    check(st == 200, "assign re-imported export to target", str(resp)[:200])
    st, d2 = cli.json("GET", f"/api/sessions/{sid2}/diff")
    rows2 = {r["name"]: r for r in d2["rows"]}
    ok = True
    for name, e in oracle["target"]["diff_rows"].items():
        r = rows2.get(name)
        got = (r["flat_diff"], r["cum_diff"]) if r else None
        if got != (e["flat_diff"], e["cum_diff"]):
            ok = False
            print(f"    roundtrip mismatch {name}: {got} != {(e['flat_diff'], e['cum_diff'])}")
    check(ok, "re-imported export reproduces original flat/cum diffs")


def test_slow_download_concurrency(cli: Client, server_port: int) -> None:
    print("== 6. slow download not interrupted by add/remove ==")
    # Build a session with a sizeable unique-stack export (~tens of KB gz).
    s = engine.STORE.create()
    b = mf.ProfileBuilder()
    b.add_sample_type("samples", "count")
    N = 12000
    for i in range(N):
        fid = b.add_function(10_000 + i, f"unique_fn_{i:05d}", f"/src/p{i % 8}/f{i % 300}.go")
        lid = 20_000 + i
        b.add_location(lid, [(fid, 1 + (i % 80))])
        b.add_sample([lid], [i + 1])
    med_path = TESTRUN / "medium-stacks.pb.gz"
    b.write_gz(med_path)
    pkg = engine.import_package(s, med_path.name, str(med_path), med_path.stat().st_size)
    snap = engine.assign_package(s, pkg.pid, "target", {"type": "samples", "unit": "count"})
    expected_total = sum(range(1, N + 1))

    # HTTP session mirror for mutations via the API server (same STORE).
    # Use the server's session id: engine sessions live in the same process
    # only when selftest imports app.server in-process — the HTTP server runs
    # in this same process, so STORE is shared.  Find sid by package pid.
    sid_med = s.id

    mutations_ok = {"n": 0, "errors": []}

    def mutate():
        time.sleep(0.25)
        try:
            for i in range(6):
                st, resp = cli.json("POST", f"/api/sessions/{sid_med}/assign",
                                    {"pid": pkg.pid, "group": "target"})
                if st != 200:
                    mutations_ok["errors"].append(f"assign target {st}: {resp}")
                st, resp = cli.json("POST", f"/api/sessions/{sid_med}/assign",
                                    {"pid": pkg.pid, "group": None})
                if st != 200:
                    mutations_ok["errors"].append(f"withdraw {st}: {resp}")
                st, _ = cli.json("GET", f"/api/sessions/{sid_med}/diff")
                if st != 200:
                    mutations_ok["errors"].append(f"diff during download {st}")
                time.sleep(0.12)
            # Re-add so final state is coherent.
            st, _ = cli.json("POST", f"/api/sessions/{sid_med}/assign",
                              {"pid": pkg.pid, "group": "target"})
            mutations_ok["n"] = 1 if st == 200 else 0
        except Exception as exc:  # noqa: BLE001
            mutations_ok["errors"].append(repr(exc))

    worker = threading.Thread(target=mutate, daemon=True)
    worker.start()

    sock = socket.create_connection(("127.0.0.1", server_port), timeout=60)
    req = (f"GET /api/sessions/{sid_med}/export HTTP/1.1\r\nHost: 127.0.0.1\r\n"
           "Connection: close\r\n\r\n").encode()
    sock.sendall(req)
    f = sock.makefile("rb")
    status_line = f.readline().decode("ascii", "replace").strip()
    headers = {}
    while True:
        line = f.readline()
        if line in (b"\r\n", b"\n", b""):
            break
        k, _, v = line.decode("ascii", "replace").partition(":")
        headers[k.strip().lower()] = v.strip()
    body_chunks = []
    while True:
        chunk = f.read(4096)  # read through the same buffered makefile
        if not chunk:
            break
        body_chunks.append(chunk)
        time.sleep(0.02)  # deliberately slow client
    f.close()
    sock.close()
    worker.join(timeout=30)

    check("200" in status_line, "slow export response status 200", status_line)
    check(not mutations_ok["errors"], "concurrent add/remove/diff all succeed during slow download",
          "; ".join(mutations_ok["errors"][:3]))
    check(mutations_ok["n"] == 1, "final re-assign succeeds")

    raw_body = b"".join(body_chunks)
    body = dechunk(raw_body) if "chunked" in headers.get("transfer-encoding", "") else raw_body
    out_path = TESTRUN / "slow-export.pb.gz"
    out_path.write_bytes(body)
    try:
        tables, n = pprofio.scan_file(out_path)
        total = 0
        def sink(chain, values, off):
            nonlocal total
            total += values[0]
        pprofio.scan_samples(out_path, pprofio.read_tables(out_path), sink)
        check(n == N and total == expected_total,
              "slow-download export complete and correct after concurrent mutations",
              f"n={n} total={total} expected={expected_total}")
    except Exception as exc:  # noqa: BLE001
        check(False, "slow-download export valid", repr(exc))


def test_memory_budget(skip: bool) -> None:
    print("== 7. 32 MiB package memory budget (fresh subprocess) ==")
    if skip:
        print("  [SKIP] --skip-memory")
        return
    probe = REPO / "scripts" / "mem_probe.py"
    fixture = FX / "legal-32m.pb.gz"
    t0 = time.time()
    proc = subprocess.run(
        [sys.executable, "-I", str(probe), str(fixture)],
        cwd=str(REPO), capture_output=True, text=True, timeout=300)
    print(f"  probe elapsed {time.time() - t0:.1f}s rc={proc.returncode}")
    if proc.stderr.strip():
        print("  probe stderr:", proc.stderr.strip()[:300])
    line = [ln for ln in proc.stdout.splitlines() if ln.startswith("{")]
    check(bool(line), "mem probe emitted JSON", proc.stdout[-400:])
    if line:
        info = json.loads(line[-1])
        print(f"  RSS delta {info['delta_mib']} MiB (budget 24) | peak {info['maxrss_mib']} MiB "
              f"| samples {info['samples']} | unique stacks {info['unique_stacks']}")
        check(info["pass"], "RSS growth < 24 MiB for ~32 MiB package",
              f"delta={info['delta_mib']} MiB")


def test_rotation_gc() -> None:
    print("== 8. package rotation releases interner entries ==")
    s = engine.STORE.create()

    def build(path: Path, names: list[str]) -> None:
        b = mf.ProfileBuilder()
        b.add_sample_type("samples", "count")
        for i, nm in enumerate(names):
            b.add_function(i + 1, nm, "app.go")
            b.add_location(i + 1, [(i + 1, 1)])
            b.add_sample([i + 1], [1])
        b.write_gz(path)

    # Baseline keeps 2 names; each round adds 4 new names and deletes them.
    base_names = ["base_a", "base_b"]
    build(TESTRUN / "rot-base.pb.gz", base_names)
    s = engine.STORE.create()
    pb = engine.import_package(s, "rot-base", str(TESTRUN / "rot-base.pb.gz"))
    snap = engine.assign_package(s, pb.pid, "baseline",
                                 {"type": "samples", "unit": "count"})
    base_gfn = {r["name"]: r["gfn"] for r in snap.rows}
    check(s.interner.live_gfns == 2, "interner starts with baseline functions only",
          str(s.interner.live_gfns))

    rounds_ok = True
    for r in range(16):
        names = [f"r{r:02d}n{i}" for i in range(4)]
        path = TESTRUN / f"rot-{r:02d}.pb.gz"
        build(path, names)
        pkg = engine.import_package(s, f"rot-{r:02d}", str(path))
        engine.assign_package(s, pkg.pid, "target")
        rows = {x["name"]: x for x in s.snapshot.rows}
        if any(rows[n]["gfn"] != base_gfn[n] for n in base_names):
            rounds_ok = False
            break
        if s.interner.live_gfns != 6:
            rounds_ok = False
            break
        engine.delete_package(s, pkg.pid)
        if s.interner.live_gfns != 2:
            rounds_ok = False
            break
    check(rounds_ok, "16 rotations keep interner at baseline + current package only",
          f"live={s.interner.live_gfns}")
    st = s.state()
    check([p["pid"] for p in st["packages"]] == [pb.pid],
          "only baseline package remains after rotations")
    check(s.snapshot.stats["functions"] == 2,
          "diff function count reports only currently referenced functions",
          str(s.snapshot.stats["functions"]))

    # A bad package must not leak staging ids into the global interner.
    bad = TESTRUN / "rot-bad.pb.gz"
    b = mf.ProfileBuilder()
    b.add_sample_type("samples", "count")
    b.add_sample([10 ** 6], [1])
    b.write_gz(bad)
    try:
        engine.import_package(s, "rot-bad", str(bad))
        check(False, "bad package rejected during rotation test")
    except pprofio.PprofError:
        check(s.interner.live_gfns == 2,
              "rejected package leaves interner unchanged",
              str(s.interner.live_gfns))


def main() -> int:
    skip_mem = "--skip-memory" in sys.argv
    manifest = ensure_fixtures()

    test_parser_fixtures(manifest)
    oracle = test_engine_oracle()

    httpd = build_server("127.0.0.1", 0)
    port = httpd.server_address[1]
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    print(f"== server on http://127.0.0.1:{port} ==")
    cli = Client(f"http://127.0.0.1:{port}")
    try:
        sid, _, _ = test_http_and_api(cli, manifest, oracle)
        test_bad_uploads_http(cli, sid, manifest)
        test_export_roundtrip(cli, sid, oracle)
        test_slow_download_concurrency(cli, port)
        test_memory_budget(skip_mem)
        test_rotation_gc()
    finally:
        httpd.shutdown()
        httpd.server_close()

    print(f"\n==== {CHECKS - len(FAILURES)}/{CHECKS} checks passed ====")
    if FAILURES:
        print("FAILURES:")
        for f in FAILURES:
            print(" -", f)
        return 1
    print("ALL SELF-TESTS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
