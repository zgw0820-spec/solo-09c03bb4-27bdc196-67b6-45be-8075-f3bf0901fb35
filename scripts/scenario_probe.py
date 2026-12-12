#!/usr/bin/env python3
"""Rotation scenario against a *separate* server process; measures its RSS.

Starts ``python -m app.server`` in a subprocess, imports one baseline package,
records VmHWM, then runs 32 rounds of (concurrent) target uploads / assign /
diff / delete exactly like the workbench operator does.  The server's peak
RSS growth versus before-baseline must stay under 24 MiB.

Run: python3 -I scripts/scenario_probe.py [--rounds N]
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

import make_fixtures as mf  # noqa: E402

FX = REPO / "fixtures"
N_FUNCS = 2048
SHARED = 1024


def proc_status(pid: int, key: str) -> int:
    with open(f"/proc/{pid}/status", "r", encoding="ascii") as fh:
        for line in fh:
            if line.startswith(key + ":"):
                return int(line.split()[1])
    raise RuntimeError(f"no {key}")


class Client:
    def __init__(self, base):
        self.base = base

    def req(self, method, path, body=None, headers=None, timeout=180):
        hdrs = dict(headers or {})
        if isinstance(body, dict):
            body = json.dumps(body).encode()
            hdrs.setdefault("Content-Type", "application/json")
        r = urllib.request.Request(self.base + path, data=body, method=method,
                                   headers=hdrs)
        try:
            with urllib.request.urlopen(r, timeout=timeout) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()

    def json(self, method, path, body=None):
        st, raw = self.req(method, path, body)
        return st, json.loads(raw)

    def upload(self, sid, name, data):
        q = urllib.parse.quote(name)
        st, raw = self.req("POST", f"/api/sessions/{sid}/packages?filename={q}",
                           body=data,
                           headers={"Content-Type": "application/gzip"})
        return st, json.loads(raw)


def gz(data: bytes) -> bytes:
    return gzip.compress(data, compresslevel=6, mtime=0)


def build_package(prefix, shared_names, bad_tail):
    b = mf.ProfileBuilder()
    b.add_sample_type("samples", "count")
    names = list(shared_names)
    while len(names) < N_FUNCS:
        names.append(f"{prefix}{len(names):04d}")
    for i, nm in enumerate(names):
        assert len(nm.encode()) <= 16
        b.add_function(i + 1, nm, "app.go")
        b.add_location(i + 1, [(i + 1, 1)])
        b.add_sample([i + 1], [1])
    if bad_tail:
        b.add_sample([10 ** 6], [1])
    return gz(b.build())


def wait_health(base, timeout=30):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with urllib.request.urlopen(base + "/api/health", timeout=2):
                return
        except Exception:
            time.sleep(0.1)
    raise RuntimeError("server did not become healthy")


def free_port() -> int:
    import socket
    s = socket.socket()
    try:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
    finally:
        s.close()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=32)
    ap.add_argument("--port", type=int, default=0)
    args = ap.parse_args()

    port = args.port or free_port()
    proc = subprocess.Popen(
        [sys.executable, "-u", "-m", "app.server", "--host", "127.0.0.1",
         "--port", str(port)],
        cwd=str(REPO), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        base = f"http://127.0.0.1:{port}"
        wait_health(base)
        cli = Client(base)
        pid_srv = proc.pid

        # Warm up the interpreter by creating the session, then record RSS.
        st, created = cli.json("POST", "/api/sessions")
        sid = created["id"]
        time.sleep(0.2)
        hwm_before_baseline = proc_status(pid_srv, "VmHWM")

        st, raw = cli.req(
            "POST", f"/api/sessions/{sid}/packages?filename=demo-baseline.pb.gz",
            body=(FX / "demo-baseline.pb.gz").read_bytes(),
            headers={"Content-Type": "application/gzip"})
        assert st == 201, (st, raw)
        base_pid = json.loads(raw)["package"]["pid"]
        st, _ = cli.json("POST", f"/api/sessions/{sid}/assign",
                         {"pid": base_pid, "group": "baseline",
                          "metric": {"type": "samples", "unit": "count"}})
        assert st == 200

        errors = []
        for r in range(args.rounds):
            shared = [f"r{r:02d}s{i:04d}" for i in range(SHARED)]
            names_a = shared + [f"r{r:02d}a{i:04d}" for i in range(N_FUNCS - SHARED)]
            names_b = shared + [f"r{r:02d}b{i:04d}" for i in range(N_FUNCS - SHARED)]
            bad = (r % 2 == 0)
            blob_a = build_package(f"r{r:02d}a", names_a, False)
            blob_b = build_package(f"r{r:02d}b", names_b, bad)

            out = {}

            def up(k, blob):
                out[k] = cli.upload(sid, k, blob)

            t1 = threading.Thread(target=up, args=("a.pb.gz", blob_a))
            t2 = threading.Thread(target=up, args=("b.pb.gz", blob_b))
            t1.start(); t2.start(); t1.join(); t2.join()

            pids = []
            for k in ("a.pb.gz", "b.pb.gz"):
                st, resp = out[k]
                if k == "b.pb.gz" and bad:
                    e = resp.get("error", {})
                    if st != 422 or e.get("code") != "DANGLING_REF" \
                            or "offset" not in e:
                        errors.append(f"r{r} bad: {st} {e}")
                    continue
                if st != 201:
                    errors.append(f"r{r} {k}: {st} {resp}")
                    continue
                pid = resp["package"]["pid"]
                pids.append(pid)
                st2, resp2 = cli.json("POST", f"/api/sessions/{sid}/assign",
                                      {"pid": pid, "group": "target"})
                if st2 != 200:
                    errors.append(f"r{r} assign: {st2} {resp2}")

            st, d = cli.json("GET", f"/api/sessions/{sid}/diff")
            if d["stats"]["functions"] != 4 + (N_FUNCS if bad
                                               else 2 * N_FUNCS - SHARED):
                errors.append(f"r{r} functions={d['stats']['functions']}")
            for pid in pids:
                cli.json("DELETE", f"/api/sessions/{sid}/packages/{pid}")
            st, d = cli.json("GET", f"/api/sessions/{sid}/diff")
            if d["stats"]["functions"] != 4:
                errors.append(f"r{r} after delete functions="
                              f"{d['stats']['functions']}")

        time.sleep(0.2)
        hwm_after = proc_status(pid_srv, "VmHWM")
        rss_after = proc_status(pid_srv, "VmRSS")
        delta = (hwm_after - hwm_before_baseline) / 1024.0
        print(json.dumps({
            "errors": errors[:10], "n_errors": len(errors),
            "rounds": args.rounds,
            "hwm_before_baseline_kb": hwm_before_baseline,
            "hwm_after_kb": hwm_after,
            "rss_after_kb": rss_after,
            "peak_delta_mib": round(delta, 2),
            "pass": not errors and delta < 24.0,
        }, ensure_ascii=False))
        return 0 if not errors and delta < 24.0 else 1
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
