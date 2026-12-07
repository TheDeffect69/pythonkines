"""Persist local demo workers and verify credentials issued by their supervisor."""

import hashlib
import hmac
import os
import re
import time
from contextlib import closing, contextmanager
from pathlib import Path

from storage import connect, initialize


INITIAL_WORKERS = {"worker-1": 4, "worker-2": 8, "worker-3": 12}
DEFAULT_STATE = Path(__file__).resolve().parent / ".lab"
WORKER_NAME = re.compile(r"worker-[1-9][0-9]{0,17}")


@contextmanager
def supervisor_lock(state):
    """One supervisor owns the children for a state directory, including after a crash."""
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (state / "supervisor.lock").open("a+b") as lockfile:
        lockfile.seek(0)
        if os.name == "nt":
            import msvcrt
            try:
                msvcrt.locking(lockfile.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as exc:
                raise ValueError("Для этого каталога состояния уже работает стенд") from exc
        else:
            import fcntl
            try:
                fcntl.flock(lockfile, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ValueError("Для этого каталога состояния уже работает стенд") from exc
        yield


def setup_fleet(path):
    initialize(path)
    with closing(connect(path)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS local_fleet (
            worker_id TEXT PRIMARY KEY, request_id TEXT UNIQUE, threads INTEGER NOT NULL,
            phase TEXT NOT NULL DEFAULT 'starting', started_at REAL, error TEXT)""")
        db.executemany("INSERT OR IGNORE INTO local_fleet(worker_id, threads) VALUES (?, ?)",
                       INITIAL_WORKERS.items())
        db.execute("UPDATE local_fleet SET phase='starting', started_at=NULL, error=NULL")


def list_specs(path):
    with closing(connect(path, timeout=2)) as db:
        return {r["worker_id"]: r["threads"] for r in db.execute("SELECT worker_id,threads FROM local_fleet")}


def mark(path, wid, phase, message=None):
    with closing(connect(path, timeout=2)) as db, db:
        db.execute("UPDATE local_fleet SET phase=?, started_at=?, error=? WHERE worker_id=?",
                   (phase, time.time(), message, wid))


def fleet_key(admin_key):
    return hmac.new(admin_key.encode("ascii"), b"local demo supervisor key v1", hashlib.sha256).hexdigest()


def local_token(key, wid):
    if not WORKER_NAME.fullmatch(wid):
        raise ValueError("Unexpected demo worker ID")
    signature = hmac.new(key.encode("ascii"), wid.encode("ascii"), hashlib.sha256).hexdigest()
    return f"lf1.{wid}.{signature}"


def identify_local_worker(token):
    key = os.getenv("LAB_FLEET_KEY")
    if not key or not os.getenv("LAB_FLEET_STATE") or not isinstance(token,str) or not token.isascii():
        return None
    parts = token.split(".")
    if len(parts) != 3 or parts[0] != "lf1" or not WORKER_NAME.fullmatch(parts[1]):
        return None
    if not hmac.compare_digest(token, local_token(key, parts[1])):
        return None
    return "agent", parts[1]


def storage_root(state, wid, shared, *, legacy=False):
    if not WORKER_NAME.fullmatch(wid):
        raise ValueError("Unexpected demo worker ID")
    base = state.resolve()
    if not legacy and base.is_relative_to(DEFAULT_STATE):
        relative = base.relative_to(DEFAULT_STATE)
        base = DEFAULT_STATE.parent / "downloads"
        if relative.parts:
            base = base / "sessions" / relative
    target = base / ("media" if shared else wid)
    if target.resolve() != target:
        raise ValueError("Каталог хранения стенда указывает на другой каталог")
    return target


def trusted_storage_root(worker_id, reported_root=None):
    directory = os.getenv("LAB_FLEET_STATE")
    if not directory or not WORKER_NAME.fullmatch(worker_id):
        return None
    state = Path(directory)
    db_path = state / "lab.sqlite"
    if not db_path.is_file():
        return None
    with closing(connect(db_path, timeout=2)) as db:
        if not db.execute("SELECT 1 FROM local_fleet WHERE worker_id=?", (worker_id,)).fetchone():
            return None
    try:
        shared = os.getenv("LAB_FLEET_SHARED_STORAGE") == "1"
        if reported_root and Path(reported_root) == state / ("media" if shared else worker_id):
            return storage_root(state, worker_id, shared, legacy=True)
        return storage_root(state, worker_id, shared)
    except (OSError, ValueError):
        return None
