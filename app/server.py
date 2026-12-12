"""pprof 差分工作台 — stdlib-only HTTP server.

Run locally:   python3 -m app.server --host 127.0.0.1 --port 8080
Docker:        docker compose up --build

API:
  GET  /api/health
  POST /api/sessions                         create session
  GET  /api/sessions/{sid}                  session state
  POST /api/sessions/{sid}/packages?filename=  raw body = .pb.gz
  DELETE /api/sessions/{sid}/packages/{pid}  delete imported package
  POST /api/sessions/{sid}/assign            {pid, group, metric?}
  POST /api/sessions/{sid}/metric           {type, unit}
  GET  /api/sessions/{sid}/diff              diff rows (flat/cum)
  GET  /api/sessions/{sid}/export           streaming target-baseline .pb.gz
  GET  /api/fixtures                         fixture manifest
  GET  /fixtures/{name}                      fixture file download
  GET  /                                     workbench UI
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import tempfile
import threading
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qsl, unquote, urlsplit

from . import engine, pprofwrite
from .pprofio import PprofError

ROOT = Path(__file__).resolve().parent.parent
WEB_DIR = Path(__file__).resolve().parent / "web"
FIXTURES_DIR = Path(os.environ.get("PPROF_FIXTURES_DIR", ROOT / "fixtures"))

SAFE_FIXTURE = re.compile(r"^[A-Za-z0-9._\-]+$")
JSON_BODY_LIMIT = 1 << 20


class ChunkedWriter:
    """File-like wrapper emitting HTTP/1.1 chunked transfer encoding."""

    def __init__(self, wfile):
        self.wfile = wfile

    def write(self, data: bytes) -> int:
        if not data:
            return 0
        self.wfile.write(f"{len(data):X}\r\n".encode("ascii"))
        self.wfile.write(data)
        self.wfile.write(b"\r\n")
        return len(data)

    def flush(self):
        self.wfile.flush()

    def close(self):
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    # Quieter, compact access log.
    def log_message(self, fmt, *args):
        sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    # ------------------------------------------------------------------ utils
    def _send_json(self, obj, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_error(self, status: int, code: str, message: str,
                    extra: dict | None = None) -> None:
        err = {"code": code, "message": message}
        if extra:
            err.update(extra)
        self._send_json({"error": err}, status=status)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        if length > JSON_BODY_LIMIT:
            raise engine.SessionError("BODY_TOO_LARGE", "JSON 请求体过大", status=413)
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise engine.SessionError("BAD_JSON", f"请求体不是合法 JSON：{exc}", status=400)
        if not isinstance(data, dict):
            raise engine.SessionError("BAD_JSON", "JSON 请求体必须是对象", status=400)
        return data

    def _spool_upload(self) -> str:
        """Stream the raw upload body to a temp file; return its path."""
        expect = self.headers.get("Expect", "")
        if "100-continue" in expect.lower():
            self.wfile.write(b"HTTP/1.1 100 Continue\r\n\r\n")
            self.wfile.flush()

        fd, tmp_path = tempfile.mkstemp(prefix="pprof-upload-", suffix=".pb.gz")
        os.close(fd)
        try:
            with open(tmp_path, "wb") as out:
                cl = self.headers.get("Content-Length")
                te = self.headers.get("Transfer-Encoding", "")
                if cl is not None:
                    remaining = int(cl)
                    while remaining > 0:
                        chunk = self.rfile.read(min(1 << 16, remaining))
                        if not chunk:
                            break
                        out.write(chunk)
                        remaining -= len(chunk)
                elif "chunked" in te.lower():
                    self._read_chunked_body(out)
                else:
                    while True:
                        chunk = self.rfile.read(1 << 16)
                        if not chunk:
                            break
                        out.write(chunk)
            return tmp_path
        except Exception:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise

    def _read_chunked_body(self, out) -> None:
        while True:
            line = self.rfile.readline()
            if not line:
                break
            size_str = line.split(b";", 1)[0].strip()
            try:
                size = int(size_str, 16)
            except ValueError:
                raise engine.SessionError("BAD_CHUNKED", "非法的 chunked 分块长度", 400)
            if size == 0:
                self.rfile.readline()  # trailing CRLF / headers
                break
            remaining = size
            while remaining > 0:
                chunk = self.rfile.read(min(1 << 16, remaining))
                if not chunk:
                    raise engine.SessionError("BAD_CHUNKED", "chunked 体提前结束", 400)
                out.write(chunk)
                remaining -= len(chunk)
            self.rfile.read(2)  # chunk trailing CRLF

    def _serve_static(self, rel: str, ctype: str) -> bool:
        path = (WEB_DIR / rel).resolve()
        if not str(path).startswith(str(WEB_DIR.resolve())) or not path.is_file():
            return False
        data = path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(data)
        return True

    def _serve_fixture(self, name: str) -> None:
        if not SAFE_FIXTURE.match(name):
            self._send_error(400, "BAD_NAME", "非法的样例文件名")
            return
        path = (FIXTURES_DIR / name)
        if not path.is_file():
            self._send_error(404, "FIXTURE_NOT_FOUND", f"样例不存在：{name}")
            return
        data = path.read_bytes()
        ctype = "application/gzip" if name.endswith((".gz", ".pb.gz")) else "application/octet-stream"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Content-Disposition", f'attachment; filename="{name}"')
        self.end_headers()
        self.wfile.write(data)

    # ------------------------------------------------------------------ GET
    def do_GET(self) -> None:
        try:
            parts = [p for p in urlsplit(self.path).path.split("/") if p != ""]
            query = dict(parse_qsl(urlsplit(self.path).query))

            if parts == ["api", "health"]:
                self._send_json({"ok": True, "service": "pprof-diff-workbench"})
                return

            if parts == ["api", "fixtures"]:
                self._handle_fixture_list()
                return

            if parts and parts[0] == "fixtures" and len(parts) == 2:
                self._serve_fixture(unquote(parts[1]))
                return

            if parts == []:
                if not self._serve_static("index.html", "text/html; charset=utf-8"):
                    self._send_error(404, "NOT_FOUND", "index.html 缺失")
                return
            if len(parts) == 1 and parts[0] in ("app.js", "styles.css", "favicon.svg"):
                ctype = {
                    "app.js": "application/javascript; charset=utf-8",
                    "styles.css": "text/css; charset=utf-8",
                    "favicon.svg": "image/svg+xml",
                }[parts[0]]
                if not self._serve_static(parts[0], ctype):
                    self._send_error(404, "NOT_FOUND", parts[0])
                return

            if len(parts) >= 2 and parts[0] == "api" and parts[1] == "sessions":
                sid = parts[2]
                session = engine.STORE.get(sid)
                if len(parts) == 3:
                    self._send_json(session.state())
                    return
                if len(parts) == 4 and parts[3] == "diff":
                    with session.lock:
                        snap = session.snapshot
                    if snap is None:
                        self._send_json({"metric": None, "stats": {}, "rows": []})
                    else:
                        self._send_json({
                            "metric": snap.metric,
                            "stats": snap.stats,
                            "rows": snap.rows,
                            "created_at": snap.created_at,
                        })
                    return
                if len(parts) == 4 and parts[3] == "export":
                    self._handle_export(session)
                    return

            self._send_error(404, "NOT_FOUND", f"未知路径：{self.path}")
        except PprofError as exc:
            self._send_error(422, exc.code, exc.message,
                             {"offset": exc.offset, "compression": exc.compression}
                             if (exc.offset is not None or exc.compression) else None)
        except engine.SessionError as exc:
            self._send_error(exc.status, exc.code, exc.message, exc.extra or None)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        except Exception as exc:  # noqa: BLE001 - keep the process alive
            traceback.print_exc()
            try:
                self._send_error(500, "INTERNAL", f"服务器内部错误：{exc}")
            except Exception:
                self.close_connection = True

    # ----------------------------------------------------------------- POST
    def do_POST(self) -> None:
        tmp_path = None
        try:
            parts = [p for p in urlsplit(self.path).path.split("/") if p != ""]
            query = dict(parse_qsl(urlsplit(self.path).query))

            if parts == ["api", "sessions"]:
                s = engine.STORE.create()
                self._send_json({"id": s.id, "state": s.state()}, status=201)
                return

            if len(parts) >= 3 and parts[0] == "api" and parts[1] == "sessions":
                sid = parts[2]
                session = engine.STORE.get(sid)

                if len(parts) == 4 and parts[3] == "packages":
                    filename = query.get("filename") or query.get("name") or "upload.pb.gz"
                    tmp_path = self._spool_upload()
                    size = os.path.getsize(tmp_path)
                    pkg = engine.import_package(session, filename, tmp_path, size)
                    self._send_json({"ok": True, "package": pkg.summary(),
                                     "state": session.state()}, status=201)
                    return

                if len(parts) == 4 and parts[3] == "assign":
                    data = self._read_json()
                    snap = engine.assign_package(
                        session, str(data.get("pid", "")),
                        data.get("group"), data.get("metric"))
                    self._send_json({"ok": True, "state": session.state(),
                                     "stats": snap.stats})
                    return

                if len(parts) == 4 and parts[3] == "metric":
                    data = self._read_json()
                    engine.lock_metric(session, data)
                    self._send_json({"ok": True, "state": session.state()})
                    return

            self._send_error(404, "NOT_FOUND", f"未知路径：{self.path}")
        except PprofError as exc:
            extra = None
            if exc.offset is not None or exc.compression is not None:
                extra = {"offset": exc.offset, "compression": exc.compression}
            self._send_error(422, exc.code, exc.message, extra)
        except engine.SessionError as exc:
            self._send_error(exc.status, exc.code, exc.message, exc.extra or None)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            try:
                self._send_error(500, "INTERNAL", f"服务器内部错误：{exc}")
            except Exception:
                self.close_connection = True
        finally:
            if tmp_path:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass

    # ----------------------------------------------------------------DELETE
    def do_DELETE(self) -> None:
        try:
            parts = [p for p in urlsplit(self.path).path.split("/") if p != ""]
            if len(parts) == 5 and parts[0] == "api" and parts[1] == "sessions" \
                    and parts[3] == "packages":
                session = engine.STORE.get(parts[2])
                engine.delete_package(session, parts[4])
                self._send_json({"ok": True, "state": session.state()})
                return
            self._send_error(404, "NOT_FOUND", f"未知路径：{self.path}")
        except engine.SessionError as exc:
            self._send_error(exc.status, exc.code, exc.message, exc.extra or None)
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self._send_error(500, "INTERNAL", f"服务器内部错误：{exc}")

    # -------------------------------------------------------------- fixtures
    def _handle_fixture_list(self) -> None:
        items = []
        manifest = FIXTURES_DIR / "manifest.json"
        meta = {}
        if manifest.is_file():
            try:
                meta = {m["name"]: m for m in json.loads(manifest.read_text("utf-8"))}
            except (json.JSONDecodeError, OSError):
                meta = {}
        if FIXTURES_DIR.is_dir():
            for p in sorted(FIXTURES_DIR.iterdir()):
                if not p.is_file() or p.name == "manifest.json":
                    continue
                if not (p.name.endswith(".gz") or p.name.endswith(".pb")):
                    continue
                m = meta.get(p.name, {})
                items.append({
                    "name": p.name,
                    "size": p.stat().st_size,
                    "kind": m.get("kind", "unknown"),
                    "expect_code": m.get("expect_code"),
                    "description": m.get("description", ""),
                })
        self._send_json({"fixtures": items, "dir": str(FIXTURES_DIR)})

    # --------------------------------------------------------------- export
    def _handle_export(self, session: engine.Session) -> None:
        with session.lock:
            snap = session.snapshot
        if snap is None or snap.metric is None:
            self._send_error(409, "METRIC_NOT_LOCKED",
                             "尚未锁定样本类型：请先把至少一个包加入基线或目标组并选择类型/单位")
            return

        self.send_response(200)
        self.send_header("Content-Type", "application/gzip")
        self.send_header(
            "Content-Disposition",
            'attachment; filename="diff-target-minus-baseline.pb.gz"')
        self.send_header("Cache-Control", "no-store")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()

        chunked = ChunkedWriter(self.wfile)
        try:
            # Snapshot is immutable; add/remove operations may proceed in
            # other threads while this slow stream is still in flight.
            pprofwrite.write_diff_gzip(snap, chunked)
            chunked.close()
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self.close_connection = True


def build_server(host: str, port: int) -> ThreadingHTTPServer:
    httpd = ThreadingHTTPServer((host, port), Handler)
    httpd.daemon_threads = True
    return httpd


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="pprof 多实例性能差分工作台")
    ap.add_argument("--host", default=os.environ.get("HOST", "127.0.0.1"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8080")))
    args = ap.parse_args(argv)
    httpd = build_server(args.host, args.port)
    sys.stderr.write(f"pprof-diff workbench on http://{args.host}:{args.port}\n")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
