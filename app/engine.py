"""Session store, cross-package normalization and diff aggregation.

Memory model: each imported package is scanned once (two streaming passes)
and every sample is folded immediately into compact per-dimension maps:

  * ``fold_cols[j][stack_key]``  summed value per normalized stack
  * ``flat_cols[j][gfn]``        leaf-first-line function sums
  * ``cum_cols[j][gfn]``         per-sample-deduped function sums

Raw samples are never retained.  Stack identity across packages is the
ordered chain of frames ``(function name, file name, line)``; a session
global :class:`Interner` assigns stable integer ids and compact varint keys.

Semantics (task spec):
  * flat  -> value of the leaf location's first line's function (chain[0]);
  * cum   -> each distinct function on the chain gets the sample value once,
             so recursive cycles / repeated inline frames never double count.

Group diffs are sums of per-package maps, so add/remove recomputation is
linear in the number of unique folded stacks.
"""

from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional

from . import pprofio
from .pprofio import Frame, PprofError, encode_varint, decode_varints


class SessionError(Exception):
    def __init__(self, code: str, message: str, status: int = 400,
                 extra: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.extra = extra or {}


class Interner:
    """Session-global canonical ids for frames and functions."""

    def __init__(self):
        self.frame_id: dict[tuple[str, str, int], int] = {}
        self.frames: list[tuple[str, str, int]] = []
        self.gfn_id: dict[tuple[str, str], int] = {}
        self.gfn_name: list[str] = []
        self.gfn_file: list[str] = []

    def chain_key(self, chain: list[Frame]):
        ids: list[int] = []
        gfns: set[int] = set()
        for fr in chain:
            fk = (fr.name, fr.file, fr.line)
            fid = self.frame_id.get(fk)
            if fid is None and fk not in self.frame_id:
                fid = len(self.frames)
                self.frame_id[fk] = fid
                self.frames.append(fk)
                gk = (fr.name, fr.file)
                if gk not in self.gfn_id:
                    self.gfn_id[gk] = len(self.gfn_name)
                    self.gfn_name.append(fr.name)
                    self.gfn_file.append(fr.file)
            gfn = self.gfn_id[(fr.name, fr.file)]
            gfns.add(gfn)
            ids.append(fid)
        key = b"".join(encode_varint(i) for i in ids)
        leaf_gfn = self.gfn_id[(chain[0].name, chain[0].file)] if chain else None
        return key, leaf_gfn, gfns


@dataclass
class Package:
    pid: str
    filename: str
    compressed_size: int
    sample_types: list[tuple[str, str]]
    counts: dict
    fold_cols: list[dict[bytes, int]]
    flat_cols: list[dict[int, int]]
    cum_cols: list[dict[int, int]]
    assigned: Optional[str] = None
    added_at: float = field(default_factory=time.time)

    def column_for(self, metric: tuple[str, str]) -> int:
        for j, pair in enumerate(self.sample_types):
            if pair == metric:
                return j
        raise SessionError(
            "METRIC_NOT_IN_PACKAGE",
            f"包 {self.filename} 不含锁定样本类型 {metric[0]!r}/{metric[1]!r}",
            status=409)

    def summary(self) -> dict:
        return {
            "pid": self.pid,
            "filename": self.filename,
            "compressed_size": self.compressed_size,
            "sample_types": [{"type": t, "unit": u} for t, u in self.sample_types],
            "samples": self.counts.get("samples", 0),
            "locations": self.counts.get("locations", 0),
            "functions": self.counts.get("functions", 0),
            "strings": self.counts.get("strings", 0),
            "unique_stacks": sum(len(d) for d in self.fold_cols),
            "assigned": self.assigned,
            "added_at": self.added_at,
        }


@dataclass
class ExportStack:
    frames: list[tuple[str, str, int]]
    value: int


@dataclass
class DiffSnapshot:
    metric: Optional[dict]
    rows: list[dict]
    export_stacks: list[ExportStack]
    stats: dict
    created_at: float


class Session:
    def __init__(self, sid: str):
        self.id = sid
        self.metric: Optional[tuple[str, str]] = None
        self.interner = Interner()
        self.packages: dict[str, Package] = {}
        self.order: list[str] = []
        self.lock = threading.RLock()
        self.snapshot: Optional[DiffSnapshot] = None
        self.created_at = time.time()
        self.updated_at = time.time()

    def state(self) -> dict:
        with self.lock:
            return {
                "id": self.id,
                "metric": ({"type": self.metric[0], "unit": self.metric[1]}
                            if self.metric else None),
                "packages": [self.packages[pid].summary() for pid in self.order
                             if pid in self.packages],
                "baseline": [pid for pid in self.order
                             if pid in self.packages
                             and self.packages[pid].assigned == "baseline"],
                "target": [pid for pid in self.order
                           if pid in self.packages
                           and self.packages[pid].assigned == "target"],
                "updated_at": self.updated_at,
            }


class SessionStore:
    def __init__(self):
        self._sessions: dict[str, Session] = {}
        self._lock = threading.Lock()

    def create(self) -> Session:
        s = Session(uuid.uuid4().hex)
        with self._lock:
            self._sessions[s.id] = s
        return s

    def get(self, sid: str) -> Session:
        with self._lock:
            s = self._sessions.get(sid)
        if s is None:
            raise SessionError("SESSION_NOT_FOUND", f"会话不存在：{sid}", status=404)
        return s


STORE = SessionStore()


# ---------------------------------------------------------------------------
# Mutations
# ---------------------------------------------------------------------------

def import_package(session: Session, filename: str, path: str,
                   compressed_size: int = 0) -> Package:
    """Validate+scan a spooled file and fold it into the session.

    The package is attached only after both passes succeed, so a malformed
    upload leaves the session (and its current snapshot) unchanged.
    """
    tables = pprofio.read_tables(path)  # pass 1; raises PprofError
    n_cols = len(tables.sample_types)
    pkg = Package(
        pid=uuid.uuid4().hex[:12],
        filename=filename or tables.source_name,
        compressed_size=compressed_size,
        sample_types=list(tables.sample_types),
        counts={"samples": 0, "locations": tables.location_count,
                "functions": tables.function_count, "strings": tables.string_count},
        fold_cols=[{} for _ in range(n_cols)],
        flat_cols=[{} for _ in range(n_cols)],
        cum_cols=[{} for _ in range(n_cols)],
    )
    interner = session.interner

    def sink(chain: list[Frame], values: list[int], offset: int) -> None:
        key, leaf_gfn, gfns = interner.chain_key(chain)
        pkg.counts["samples"] += 1
        for j, v in enumerate(values):
            fold = pkg.fold_cols[j]
            fold[key] = fold.get(key, 0) + v
            flat = pkg.flat_cols[j]
            flat[leaf_gfn] = flat.get(leaf_gfn, 0) + v
            cum = pkg.cum_cols[j]
            for g in gfns:  # per-sample dedup -> recursion-safe cum
                cum[g] = cum.get(g, 0) + v

    pprofio.scan_samples(path, tables, sink)  # pass 2; raises PprofError

    with session.lock:
        session.packages[pkg.pid] = pkg
        session.order.append(pkg.pid)
        session.updated_at = time.time()
        session.snapshot = recompute_locked(session)
    return pkg


def delete_package(session: Session, pid: str) -> None:
    with session.lock:
        if pid not in session.packages:
            raise SessionError("PACKAGE_NOT_FOUND", f"包不存在：{pid}", status=404)
        del session.packages[pid]
        session.order = [p for p in session.order if p != pid]
        session.updated_at = time.time()
        session.snapshot = recompute_locked(session)


def assign_package(session: Session, pid: str, group: Optional[str],
                   metric: Optional[dict] = None) -> DiffSnapshot:
    """Add/withdraw a single package to/from baseline|target."""
    if group not in (None, "baseline", "target"):
        raise SessionError("BAD_GROUP", f"非法分组：{group!r}", status=400)
    with session.lock:
        pkg = session.packages.get(pid)
        if pkg is None:
            raise SessionError("PACKAGE_NOT_FOUND", f"包不存在：{pid}", status=404)

        if group is not None:
            if session.metric is None:
                if not metric or metric.get("type") is None \
                        or metric.get("unit") is None:
                    raise SessionError("METRIC_REQUIRED",
                                       "首次分组前必须指定锁定的样本类型与单位", status=400)
                pair = (str(metric["type"]), str(metric["unit"]))
                pkg.column_for(pair)
                session.metric = pair
            else:
                pair = session.metric
                if metric and (str(metric.get("type", pair[0])),
                               str(metric.get("unit", pair[1]))) != pair:
                    raise SessionError("METRIC_LOCKED",
                                       f"会话已锁定样本类型 {pair[0]!r}/{pair[1]!r}，"
                                       "不能改用其他类型/单位", status=409)
                pkg.column_for(pair)

        pkg.assigned = group
        session.updated_at = time.time()
        session.snapshot = recompute_locked(session)
        return session.snapshot


def lock_metric(session: Session, metric: dict) -> None:
    pair = (str(metric["type"]), str(metric["unit"]))
    with session.lock:
        if session.metric is not None and session.metric != pair:
            raise SessionError("METRIC_LOCKED",
                               f"会话已锁定 {session.metric[0]!r}/{session.metric[1]!r}",
                               status=409)
        if not any(_has_pair(p, pair) for p in session.packages.values()):
            raise SessionError("METRIC_NOT_AVAILABLE",
                               f"没有任何已上传包包含 {pair[0]!r}/{pair[1]!r}",
                               status=409)
        with session.lock:
            session.metric = pair
            session.updated_at = time.time()
            session.snapshot = recompute_locked(session)


def _has_pair(pkg: Package, pair: tuple[str, str]) -> bool:
    try:
        pkg.column_for(pair)
        return True
    except SessionError:
        return False


# ---------------------------------------------------------------------------
# Snapshot recomputation (sum per-package folded maps)
# ---------------------------------------------------------------------------

def recompute_locked(session: Session) -> DiffSnapshot:
    metric = session.metric
    stats = {
        "baseline_packages": 0, "target_packages": 0,
        "baseline_samples": 0, "target_samples": 0,
        "baseline_stacks": 0, "target_stacks": 0,
        "functions": len(session.interner.gfn_name),
        "export_stacks": 0,
    }
    if metric is None:
        return DiffSnapshot(metric=None, rows=[], export_stacks=[],
                            stats=stats, created_at=time.time())

    stack_sum: dict[str, dict[bytes, int]] = {"baseline": {}, "target": {}}
    flat_sum: dict[str, dict[int, int]] = {"baseline": {}, "target": {}}
    cum_sum: dict[str, dict[int, int]] = {"baseline": {}, "target": {}}

    for pid in session.order:
        pkg = session.packages.get(pid)
        if pkg is None or pkg.assigned is None:
            continue
        group = pkg.assigned
        ci = pkg.column_for(metric)
        stats[f"{group}_packages"] += 1
        stats[f"{group}_samples"] += pkg.counts.get("samples", 0)

        ssum, fsum, csum = stack_sum[group], flat_sum[group], cum_sum[group]
        for key, v in pkg.fold_cols[ci].items():
            ssum[key] = ssum.get(key, 0) + v
        for g, v in pkg.flat_cols[ci].items():
            fsum[g] = fsum.get(g, 0) + v
        for g, v in pkg.cum_cols[ci].items():
            csum[g] = csum.get(g, 0) + v

    stats["baseline_stacks"] = len(stack_sum["baseline"])
    stats["target_stacks"] = len(stack_sum["target"])

    rows: list[dict] = []
    all_gfns = set(flat_sum["baseline"]) | set(flat_sum["target"]) \
        | set(cum_sum["baseline"]) | set(cum_sum["target"])
    for gfn in all_gfns:
        fb = flat_sum["baseline"].get(gfn, 0)
        ft = flat_sum["target"].get(gfn, 0)
        cb = cum_sum["baseline"].get(gfn, 0)
        ct = cum_sum["target"].get(gfn, 0)
        rows.append({
            "gfn": gfn,
            "name": session.interner.gfn_name[gfn],
            "file": session.interner.gfn_file[gfn],
            "flat_baseline": fb, "flat_target": ft, "flat_diff": ft - fb,
            "cum_baseline": cb, "cum_target": ct, "cum_diff": ct - cb,
        })
    rows.sort(key=lambda r: (-abs(r["cum_diff"]), -abs(r["flat_diff"]), r["name"]))

    export_stacks: list[ExportStack] = []
    for key in set(stack_sum["baseline"]) | set(stack_sum["target"]):
        net = stack_sum["target"].get(key, 0) - stack_sum["baseline"].get(key, 0)
        if net == 0:
            continue  # 剔除全零样本
        frames = [session.interner.frames[fid]
                  for fid in decode_varints(key)]
        export_stacks.append(ExportStack(frames=frames, value=net))
    export_stacks.sort(key=lambda es: (
        -abs(es.value), tuple((n, f, ln) for n, f, ln in es.frames)))
    stats["export_stacks"] = len(export_stacks)

    return DiffSnapshot(metric={"type": metric[0], "unit": metric[1]},
                        rows=rows, export_stacks=export_stacks,
                        stats=stats, created_at=time.time())
