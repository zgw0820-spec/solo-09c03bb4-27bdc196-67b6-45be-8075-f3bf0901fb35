"""Session store, cross-package normalization and diff aggregation.

Memory model: each imported package is scanned once (two streaming passes)
and every sample is folded immediately into compact per-dimension maps:

  * ``fold_cols[j][stack_key]``  summed value per normalized stack
  * ``flat_cols[j][gfn]``        leaf-first-line function sums
  * ``cum_cols[j][gfn]``         per-sample-deduped function sums

Raw samples are never retained.  Stack identity across packages is the
ordered chain of frames ``(function name, file name, line)``; a session
global :class:`Interner` assigns stable integer ids and compact varint keys.

The interner is reference counted per package.  Deleting a package releases
its frames/functions and entries that are no longer referenced by *any*
remaining package are dropped, so a long-lived session that rotates target
packages keeps memory proportional to the packages that currently exist,
not to everything ever imported.  Global ids are never relocated, and ids
whose references all disappear go on a free list for reuse, which keeps the
``gfn`` of a still-referenced function stable across add/remove operations.

Decoding is lock-free: a per-import :class:`StagingInterner` assigns package
local ids while the two passes stream (other requests may group/delete
packages meanwhile), and only the short merge/commit at the end takes the
session lock.  A package rejected during the second pass therefore leaves
neither a package nor interner entries behind.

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


FrameKey = tuple[str, str, int]
GfnKey = tuple[str, str]


class Interner:
    """Session-global canonical ids for frames and functions.

    Entries are reference counted per package.  Ids are never moved (so a
    function that stays referenced keeps its ``gfn`` forever) and ids whose
    reference count drops to zero go on a free list for reuse, keeping the
    backing lists proportional to what is currently alive.
    """

    __slots__ = ("frame_id", "frames", "frame_refs", "_free_frames",
                 "gfn_id", "gfn_name", "gfn_file", "gfn_refs", "_free_gfns",
                 "live_gfns")

    def __init__(self):
        self.frame_id: dict[FrameKey, int] = {}
        self.frames: list[FrameKey | None] = []
        self.frame_refs: list[int] = []
        self._free_frames: list[int] = []
        self.gfn_id: dict[GfnKey, int] = {}
        self.gfn_name: list[str | None] = []
        self.gfn_file: list[str | None] = []
        self.gfn_refs: list[int] = []
        self._free_gfns: list[int] = []
        self.live_gfns = 0

    # -- frames -----------------------------------------------------------
    def acquire_frame(self, key: FrameKey) -> int:
        fid = self.frame_id.get(key)
        if fid is not None:
            self.frame_refs[fid] += 1
            return fid
        if self._free_frames:
            fid = self._free_frames.pop()
            self.frames[fid] = key
            self.frame_refs[fid] = 1
        else:
            fid = len(self.frames)
            self.frames.append(key)
            self.frame_refs.append(1)
        self.frame_id[key] = fid
        return fid

    def release_frame(self, fid: int) -> None:
        refs = self.frame_refs[fid]
        if refs > 1:
            self.frame_refs[fid] = refs - 1
            return
        self.frame_refs[fid] = 0
        key = self.frames[fid]
        if key is not None:
            del self.frame_id[key]
        self.frames[fid] = None
        self._free_frames.append(fid)

    # -- functions (name, file) ------------------------------------------
    def acquire_gfn(self, key: GfnKey) -> int:
        gid = self.gfn_id.get(key)
        if gid is not None:
            self.gfn_refs[gid] += 1
            return gid
        if self._free_gfns:
            gid = self._free_gfns.pop()
            self.gfn_name[gid] = key[0]
            self.gfn_file[gid] = key[1]
            self.gfn_refs[gid] = 1
        else:
            gid = len(self.gfn_name)
            self.gfn_name.append(key[0])
            self.gfn_file.append(key[1])
            self.gfn_refs.append(1)
        self.gfn_id[key] = gid
        self.live_gfns += 1
        return gid

    def release_gfn(self, gid: int) -> None:
        refs = self.gfn_refs[gid]
        if refs > 1:
            self.gfn_refs[gid] = refs - 1
            return
        self.gfn_refs[gid] = 0
        name = self.gfn_name[gid]
        fname = self.gfn_file[gid]
        if name is not None:
            del self.gfn_id[(name, fname)]
        self.gfn_name[gid] = None
        self.gfn_file[gid] = None
        self.live_gfns -= 1
        self._free_gfns.append(gid)


class StagingInterner:
    """Package-local interning used while decoding, outside the session lock.

    It hands out dense local ids (0..n-1) for frames/functions and returns
    compact local stack keys.  At commit the package's maps are remapped to
    the session-global ids under a short lock, so concurrent uploads never
    block grouping/deletion and a rejected upload leaves no global trace.
    """

    __slots__ = ("frame_id", "frame_keys", "gfn_id", "gfn_keys")

    def __init__(self):
        self.frame_id: dict[FrameKey, int] = {}
        self.frame_keys: list[FrameKey] = []
        self.gfn_id: dict[GfnKey, int] = {}
        self.gfn_keys: list[GfnKey] = []

    def chain_key(self, chain: list[Frame]):
        ids: list[int] = []
        gfns: set[int] = set()
        frame_id = self.frame_id
        gfn_id = self.gfn_id
        for fr in chain:
            fk = (fr.name, fr.file, fr.line)
            fid = frame_id.get(fk)
            if fid is None:
                fid = len(self.frame_keys)
                frame_id[fk] = fid
                self.frame_keys.append(fk)
                gk = (fr.name, fr.file)
                if gk not in gfn_id:
                    gfn_id[gk] = len(self.gfn_keys)
                    self.gfn_keys.append(gk)
            gfns.add(gfn_id[(fr.name, fr.file)])
            ids.append(fid)
        key = b"".join(encode_varint(i) for i in ids)
        leaf_gfn = gfn_id[(chain[0].name, chain[0].file)] if chain else None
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
    # Global frame/gfn ids this package holds a reference on, for release.
    _held_frames: list[int] = field(default_factory=list, repr=False)
    _held_gfns: list[int] = field(default_factory=list, repr=False)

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

def _remap_package(pkg: Package, staging: StagingInterner,
                   interner: Interner) -> None:
    """Translate package-local staged ids to session-global ids.

    Called under ``session.lock``.  Acquires one reference on every frame and
    ``(name, file)`` identity this package uses, so deletion can release them.
    """
    frame_map = [interner.acquire_frame(k) for k in staging.frame_keys]
    gfn_map = [interner.acquire_gfn(k) for k in staging.gfn_keys]
    pkg._held_frames = frame_map
    pkg._held_gfns = gfn_map

    for col in pkg.fold_cols:
        remapped: dict[bytes, int] = {}
        for key, v in col.items():
            ids = [frame_map[fid] for fid in decode_varints(key)]
            nk = b"".join(encode_varint(i) for i in ids)
            remapped[nk] = remapped.get(nk, 0) + v
        col.clear()
        col.update(remapped)
    for cols in (pkg.flat_cols, pkg.cum_cols):
        for col in cols:
            remapped = {gfn_map[g]: v for g, v in col.items()}
            col.clear()
            col.update(remapped)


def _release_package(pkg: Package, interner: Interner) -> None:
    """Drop a deleted package's references into the session interner."""
    for fid in pkg._held_frames:
        interner.release_frame(fid)
    for gid in pkg._held_gfns:
        interner.release_gfn(gid)
    pkg._held_frames = []
    pkg._held_gfns = []


def import_package(session: Session, filename: str, path: str,
                   compressed_size: int = 0) -> Package:
    """Validate+scan a spooled file and fold it into the session.

    Decoding (both passes) uses a package-local :class:`StagingInterner` and
    takes no session lock, so concurrent grouping/deletion proceeds while a
    large upload is decoded.  The package is attached only after both passes
    succeed, so a malformed upload leaves the session (and its current
    snapshot and interner) unchanged; the global interner is touched only in
    the short commit at the end.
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
    staging = StagingInterner()

    def sink(chain: list[Frame], values: list[int], offset: int) -> None:
        key, leaf_gfn, gfns = staging.chain_key(chain)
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
        _remap_package(pkg, staging, session.interner)
        session.packages[pkg.pid] = pkg
        session.order.append(pkg.pid)
        session.updated_at = time.time()
        session.snapshot = recompute_locked(session)
    return pkg


def delete_package(session: Session, pid: str) -> None:
    with session.lock:
        pkg = session.packages.get(pid)
        if pkg is None:
            raise SessionError("PACKAGE_NOT_FOUND", f"包不存在：{pid}", status=404)
        del session.packages[pid]
        session.order = [p for p in session.order if p != pid]
        _release_package(pkg, session.interner)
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
        "functions": session.interner.live_gfns,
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
