"""Start a local, persistent three-worker lab."""

import argparse
import getpass
import json
import os
import secrets
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path
import server_fleet
import provider_settings


PROJECT = Path(__file__).resolve().parent
WORKERS = tuple(server_fleet.INITIAL_WORKERS)


def credentials(directory):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = directory / "credentials.json"
    if not path.exists():
        tokens = {name: secrets.token_urlsafe(32) for name in ("admin", "operator", "viewer", *WORKERS)}
        with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as out:
            json.dump(tokens, out, indent=2)
    return json.loads(path.read_text(encoding="utf-8"))


def main():
    if hasattr(sys.stdout, "reconfigure") and not sys.stdout.isatty():
        sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, default=Path(".lab"))
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--mock-port", type=int, default=8091)
    parser.add_argument("--shared-storage", action="store_true", help="Use one shared media directory")
    parser.add_argument("--kinescope", action="store_true",
                        help="Для Kinescope запросить токен в терминале, если LAB_KINESCOPE_TOKEN не задан")
    sources = parser.add_mutually_exclusive_group()
    sources.add_argument("--catalog", type=Path, help="Manifest of local files with download permissions")
    sources.add_argument("--kinescope-index", type=Path, help="Index of videos in the Kinescope workspace")
    parser.add_argument("--check-public-pages", action="store_true",
                        help="Check public numerical pages with the Kinescope source")
    args = parser.parse_args()
    if args.check_public_pages and not args.kinescope_index:
        parser.error("--check-public-pages requires --kinescope-index")
    workspace_token = provider_settings.current_token(provider_settings.token_file(args.state.resolve()))
    if args.kinescope and not workspace_token:
        if not sys.stdin or not sys.stdin.isatty():
            parser.error("Для запуска без терминала задайте LAB_KINESCOPE_TOKEN.")
        workspace_token = getpass.getpass("Вставьте API-токен Kinescope и нажмите Enter (ввод скрыт): ").strip()
        if not workspace_token or not workspace_token.isascii() or not all(33 <= ord(c) <= 126 for c in workspace_token):
            parser.error("Введите токен Kinescope целиком, без пробелов.")
    state = args.state.resolve()
    with server_fleet.supervisor_lock(state):
        run(args, state, parser, workspace_token)


def run(args, state, parser, workspace_token):
    tokens = credentials(state)
    db = state/"lab.sqlite"
    try:
        server_fleet.setup_fleet(db)
    except sqlite3.OperationalError as exc:
        if (getattr(exc, "sqlite_errorcode", 0) & 255) != sqlite3.SQLITE_CANTOPEN:
            raise
        denied = []
        for file in (db, db.with_suffix(".sqlite-wal"), db.with_suffix(".sqlite-shm")):
            try:
                with file.open("rb"):
                    pass
            except PermissionError:
                denied.append(file.name)
            except OSError:
                continue
        detail = " Нет доступа к " + ", ".join(denied) + "." if denied else ""
        parser.exit(1, f"SQLite не удалось открыть базу {db}.{detail}\n"
                    "Для продолжения прежней сессии проверьте доступ к базе, журналам и каталогу. "
                    "Не удаляйте журналы: в них могут быть последние записи.\n"
                    "Для отдельной сессии укажите новый каталог через --state.\n")
    key = server_fleet.fleet_key(tokens["admin"])
    base = f"http://127.0.0.1:{args.port}"
    source = f"http://127.0.0.1:{args.mock_port}"
    children = {}
    launch_specs = {}
    restart_at = {}
    interrupted = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: interrupted.set())
    signal.signal(signal.SIGINT, lambda *_: interrupted.set())
    def start(name, script, arguments, private_env=None):
        launch_specs[name] = script, arguments, private_env
        env = {k: v for k, v in os.environ.items() if not k.startswith("LAB_")}
        env.update(private_env or {})
        children[name] = subprocess.Popen([sys.executable, "-u", str(PROJECT / script), *map(str, arguments)],
                                          env=env, cwd=PROJECT)

    worker_env = {"LAB_KINESCOPE_TOKEN_FILE": str(provider_settings.token_file(state))}
    if workspace_token:
        worker_env["LAB_KINESCOPE_TOKEN"] = workspace_token

    def launch_worker(name, threads):
        root = server_fleet.storage_root(state, name, args.shared_storage)
        extra = ["--shared-storage"] if args.shared_storage else []
        if name in WORKERS and args.check_public_pages:
            extra.append("--check-public-pages")
        token = tokens[name] if name in WORKERS else server_fleet.local_token(key, name)
        server_fleet.mark(db, name, "started")
        start(name, "agent.py", ["--coordinator", base, "--source", source, "--id", name,
              "--threads", threads, "--storage", root, *extra],
              {**worker_env, "LAB_WORKER_TOKEN": token})

    try:
        if args.kinescope_index:
            if not workspace_token or not args.kinescope_index.is_file():
                parser.error("Kinescope requires an index file and LAB_KINESCOPE_TOKEN")
            source = "kinescope"
            worker_env["LAB_KINESCOPE_INDEX"] = str(args.kinescope_index.resolve())
        else:
            profile = ["--catalog", args.catalog.resolve()] if args.catalog else ["--config", PROJECT/"fixtures/demo.json"]
            start("mock", "mock_service.py", ["--port", args.mock_port, *profile])
        api_env = {f"LAB_{role.upper()}_TOKEN": tokens[role] for role in ("admin", "operator", "viewer")}
        api_env["LAB_WORKER_TOKENS"] = json.dumps({w: tokens[w] for w in WORKERS})
        api_env.update(LAB_FLEET_STATE=str(state), LAB_FLEET_KEY=key, LAB_KINESCOPE_TOKEN_FILE=worker_env["LAB_KINESCOPE_TOKEN_FILE"],
                       LAB_FLEET_SHARED_STORAGE="1" if args.shared_storage else "0")
        if "LAB_KINESCOPE_TOKEN" in worker_env:
            api_env["LAB_KINESCOPE_TOKEN"] = worker_env["LAB_KINESCOPE_TOKEN"]
        start("coordinator", "coordinator.py", ["--port", args.port, "--db", db], api_env)
        ready_since = time.monotonic()
        print(f"Панель: {base}\nЛокальные ключи ролей: {state/'credentials.json'}\nОстановка стенда: Ctrl+C",
              flush=True)
        while not interrupted.is_set():
            now = time.monotonic()
            for name in ("mock", "coordinator"):
                child = children.get(name)
                if child is None or child.poll() is None:
                    continue
                if name == "mock" or now - ready_since < 2:
                    raise SystemExit(f"{name} остановлен, код {child.returncode}")
                if now >= restart_at.setdefault(name, now + 2):
                    start(name, *launch_specs[name])
                    del restart_at[name]
            try:
                for name, threads in server_fleet.list_specs(db).items():
                    child = children.get(name)
                    if child and child.poll() is None:
                        continue
                    if child and name not in restart_at:
                        server_fleet.mark(db, name, "failed", f"Процесс завершён, код {child.returncode}. Повторный запуск через 40 с.")
                        restart_at[name] = now + 40
                    if now < restart_at.get(name, 0):
                        continue
                    try:
                        launch_worker(name, threads)
                    except (OSError, ValueError):
                        server_fleet.mark(db, name, "failed", "Не удалось запустить агент. Повторный запуск через 40 с.")
                        restart_at[name] = now + 40
                    else:
                        restart_at.pop(name, None)
            except sqlite3.OperationalError:
                # Keep the supervised processes alive while the database is unavailable.
                pass
            interrupted.wait(0.5)
    finally:
        for child in reversed(list(children.values())):
            if child.poll() is None:
                child.terminate()
        for child in children.values():
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


if __name__ == "__main__":
    main()
