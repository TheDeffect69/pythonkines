"""Provision remote Docker agents through short-lived Ansible credentials."""

import hashlib
import json
import os
import re
import secrets
import subprocess
import tempfile
import threading
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit



PROJECT = Path(__file__).resolve().parent
PLAYBOOK = PROJECT / "ansible" / "deploy_agent.yml"
STATUSES = {"queued", "installing", "waiting", "online", "failed"}
FIELDS = {"request_id", "name", "host", "port", "user", "auth_type", "password",
          "private_key", "sudo_password", "threads"}
DEFAULT_AGENT_IMAGE = "ghcr.io/thedeffect69/pythonkines-agent:ver6"
DEFAULT_DEPLOY_TIMEOUT = 1200
IMAGE_REFERENCE = re.compile(
    r"(?:[a-z0-9]+(?:[._-][a-z0-9]+)*(?::[0-9]+)?/)*"
    r"[a-z0-9]+(?:[._-][a-z0-9]+)*"
    r"(?::[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}|@sha256:[a-f0-9]{64})?"
)


class DeployError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def token_digest(token):
    if not isinstance(token, str):
        return ""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def worker_for_token(db, token):
    digest = token_digest(token)
    if not digest:
        return None
    row = db.execute("SELECT id FROM managed_servers WHERE token_hash=? AND retired_at IS NULL", (digest,)).fetchone()
    return row[0] if row else None


def _text(value, label, pattern, maximum=256):
    if not isinstance(value, str) or not value or len(value) > maximum or not re.fullmatch(pattern, value):
        raise DeployError(400, f"Некорректное поле {label}")
    return value


def _secret(value, label, maximum=16384, required=True):
    if value in (None, "") and not required:
        return ""
    if not isinstance(value, str) or not value or len(value) > maximum or "\0" in value:
        raise DeployError(400, f"Некорректное поле {label}")
    return value


def validate(data):
    if not isinstance(data, dict) or set(data) - FIELDS:
        raise DeployError(400, "Некорректные параметры сервера")
    try:
        request_id = str(uuid.UUID(data.get("request_id", "")))
    except (ValueError, TypeError, AttributeError):
        raise DeployError(400, "request_id должен быть UUID") from None
    name = _text(data.get("name"), "name", r"[^\x00-\x1f]{1,120}", 120)
    host = _text(data.get("host"), "host", r"[A-Za-z0-9][A-Za-z0-9.:-]{0,252}", 253)
    user = _text(data.get("user"), "user", r"[A-Za-z_][A-Za-z0-9_-]{0,63}", 64)
    port = data.get("port", 22)
    threads = data.get("threads", 4)
    if type(port) is not int or not 1 <= port <= 65535:
        raise DeployError(400, "Порт должен быть целым числом от 1 до 65535")
    if type(threads) is not int or not 1 <= threads <= 512:
        raise DeployError(400, "Число потоков должно быть от 1 до 512")
    auth_type = data.get("auth_type")
    if auth_type not in ("password", "key"):
        raise DeployError(400, "Выберите пароль или SSH-ключ")
    password = _secret(data.get("password"), "password", 1024, auth_type == "password")
    private_key = _secret(data.get("private_key"), "private_key", 16384, auth_type == "key")
    if private_key and "PRIVATE KEY" not in private_key:
        raise DeployError(400, "Поле private_key не похоже на SSH-ключ")
    sudo_password = _secret(data.get("sudo_password"), "sudo_password", 1024, False)
    return dict(request_id=request_id, name=name, host=host, port=port, user=user,
                auth_type=auth_type, password=password, private_key=private_key,
                sudo_password=sudo_password, threads=threads)


def summary(row):
    record = dict(row)
    return {key:record[key] for key in ("id", "name", "host", "port", "ssh_user", "auth_type",
            "threads", "status", "detail", "created_at", "updated_at")}


def list_servers(db):
    return [summary(row) for row in db.execute("SELECT * FROM managed_servers WHERE retired_at IS NULL ORDER BY created_at DESC")]


def get_server(db, server_id):
    row = db.execute("SELECT * FROM managed_servers WHERE id=? AND retired_at IS NULL", (server_id,)).fetchone()
    if not row:
        raise DeployError(404, "Сервер не найден")
    return summary(row)


def _production_inputs(svc):
    public_url = os.getenv("LAB_PUBLIC_URL", "")
    parsed = urlsplit(public_url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.hostname in ("localhost", "127.0.0.1", "::1"):
        raise DeployError(409, "Укажите реальный COORDINATOR_PUBLIC_HOST в .env и перезапустите Compose")
    cert = Path(os.getenv("LAB_TLS_CERT") or Path(svc.path).resolve().parent / "tls" / "server.crt")
    if not cert.is_file():
        raise DeployError(409, "TLS-сертификат координатора не найден")
    image = os.getenv("LAB_AGENT_IMAGE", DEFAULT_AGENT_IMAGE).strip()
    if not IMAGE_REFERENCE.fullmatch(image):
        raise DeployError(409, "Некорректный образ агента в LAB_AGENT_IMAGE")
    try:
        timeout = int(os.getenv("LAB_AGENT_DEPLOY_TIMEOUT", str(DEFAULT_DEPLOY_TIMEOUT)))
    except ValueError:
        raise DeployError(409, "LAB_AGENT_DEPLOY_TIMEOUT должен быть целым числом") from None
    if not 60 <= timeout <= 7200:
        raise DeployError(409, "LAB_AGENT_DEPLOY_TIMEOUT должен быть от 60 до 7200 секунд")
    return public_url.rstrip("/"), cert, image, timeout


def queue(svc, db, data, actor, retry_id=None):
    values = validate(data)
    existing = db.execute("SELECT * FROM managed_servers WHERE request_id=?", (values["request_id"],)).fetchone()
    if existing:
        return get_server(db,existing["id"])
    public_url, cert, agent_image, deploy_timeout = _production_inputs(svc)
    worker_id = retry_id or "remote-" + uuid.uuid4().hex[:12]
    worker_token = secrets.token_urlsafe(32)
    now = time.time()
    if retry_id:
        previous=get_server(db,retry_id)
        if previous["status"]!="failed":
            raise DeployError(409,"Повтор установки доступен после ошибки")
        if (previous["host"],previous["port"])!=(values["host"],values["port"]):
            raise DeployError(400,"При повторной установке сохраните хост и порт")
        db.execute("""UPDATE managed_servers SET request_id=?,name=?,ssh_user=?,auth_type=?,threads=?,
            token_hash=?,status='queued',detail=NULL,updated_at=? WHERE id=?""",
            (values["request_id"],values["name"],values["user"],values["auth_type"],values["threads"],
             token_digest(worker_token),now,worker_id))
    else:
        db.execute("""INSERT INTO managed_servers
        (id,request_id,name,host,port,ssh_user,auth_type,threads,token_hash,status,created_at,updated_at)
        VALUES(?,?,?,?,?,?,?,?,?,'queued',?,?)""",
        (worker_id, values["request_id"], values["name"], values["host"], values["port"],
         values["user"], values["auth_type"], values["threads"], token_digest(worker_token), now, now))
    server = {**values, "id":worker_id}
    credentials = dict(worker_token=worker_token,
                       password=values["password"], private_key=values["private_key"],
                       sudo_password=values["sudo_password"])
    thread = threading.Thread(target=_deploy,
                              args=(svc, server, credentials, public_url, cert,
                                    agent_image, deploy_timeout),
                              name=f"deploy-{worker_id}", daemon=True)
    thread.start()
    return get_server(db, worker_id)


RESTART_DETAIL = "Установка прервана перезапуском координатора. Повторите установку."


def recover_interrupted(db, now):
    for row in db.execute("""SELECT s.id,s.updated_at,w.last_heartbeat FROM managed_servers s
        LEFT JOIN workers w ON w.id=s.id WHERE s.retired_at IS NULL
        AND s.status IN ('queued','installing','waiting')""").fetchall():
        fresh=(row["last_heartbeat"] or 0)>=max(now-15,row["updated_at"])
        status,detail=("online","Агент на связи") if fresh else ("failed",RESTART_DETAIL)
        db.execute("UPDATE managed_servers SET status=?,detail=?,updated_at=? WHERE id=?",(status,detail,now,row["id"]))


def record_presence(db, worker_id, now):
    db.execute("""UPDATE managed_servers SET status='online',detail='Агент на связи',updated_at=?
        WHERE id=? AND retired_at IS NULL AND status='failed' AND detail=?""",(now,worker_id,RESTART_DETAIL))


def retire(db, worker_id):
    instance=get_server(db,worker_id)
    if instance["status"] in {"queued","installing","waiting"}:
        raise DeployError(409,"Дождитесь завершения установки")
    db.execute("UPDATE workers SET enabled=0 WHERE id=?",(worker_id,))
    db.execute("UPDATE managed_servers SET retired_at=? WHERE id=?",(time.time(),worker_id))
    db.execute("""UPDATE range_chunks SET status='queued',leased_by=NULL,lease_expires_at=NULL,updated_at=?
        WHERE leased_by=? AND status='leased'""",(time.time(),worker_id))
    db.execute("DELETE FROM draining_workers WHERE worker_id=?",(worker_id,))
    return {"id":worker_id}


def _set_status(svc, worker_id, status, detail=None):
    if status not in STATUSES:
        raise ValueError("Unknown deployment status")
    with svc.transaction() as db:
        db.execute("UPDATE managed_servers SET status=?,detail=?,updated_at=? WHERE id=?",
                   (status, detail, time.time(), worker_id))


def _temporary_file(path, content):
    path.write_text(content, encoding="utf-8")
    os.chmod(path, 0o600)
    return path


def run_ansible(server, credentials, public_url, cert, agent_image=None, deploy_timeout=None):
    agent_image = agent_image or DEFAULT_AGENT_IMAGE
    deploy_timeout = deploy_timeout or DEFAULT_DEPLOY_TIMEOUT
    with tempfile.TemporaryDirectory(prefix="video-lab-ansible-") as directory:
        root = Path(directory)
        known_hosts = root / "known_hosts"
        inventory_host = {
            "ansible_host": server["host"], "ansible_port": server["port"],
            "ansible_user": server["user"], "ansible_become": True,
        }
        if server["auth_type"] == "password":
            inventory_host["ansible_password"] = credentials["password"]
            inventory_host["ansible_become_password"] = credentials["sudo_password"] or credentials["password"]
        else:
            key = _temporary_file(root / "identity", credentials["private_key"])
            inventory_host["ansible_ssh_private_key_file"] = str(key)
            if credentials["sudo_password"]:
                inventory_host["ansible_become_password"] = credentials["sudo_password"]
        inventory = {"all":{"hosts":{"target":inventory_host}}}
        inventory_file = _temporary_file(root / "inventory.json", json.dumps(inventory))
        variables = {
            "worker_id":server["id"], "worker_threads":server["threads"],
            "coordinator_url":public_url, "worker_token":credentials["worker_token"],
            "coordinator_cert_file":str(cert), "agent_image":agent_image,
        }
        variables_file = _temporary_file(root / "variables.json", json.dumps(variables))
        environment = os.environ.copy()
        environment.update(ANSIBLE_HOST_KEY_CHECKING="True",
            ANSIBLE_SSH_ARGS=f"-o UserKnownHostsFile={known_hosts} -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10")
        process = subprocess.run(["ansible-playbook", "-i", str(inventory_file), str(PLAYBOOK),
                                  "--extra-vars", "@" + str(variables_file)],
                                 cwd=PROJECT, env=environment, capture_output=True, text=True,
                                  timeout=deploy_timeout, check=False)
        if process.returncode:
            output = (process.stdout + "\n" + process.stderr)[-6000:]
            for secret in credentials.values():
                if secret:
                    output = output.replace(str(secret), "***")
            raise RuntimeError(output.strip() or f"ansible-playbook завершился с кодом {process.returncode}")


def _deploy(svc, server, credentials, public_url, cert, agent_image, deploy_timeout):
    try:
        started=time.time()
        _set_status(svc, server["id"], "installing", "Ansible устанавливает Docker и загружает готовый образ")
        run_ansible(server, credentials, public_url, cert, agent_image, deploy_timeout)
        _set_status(svc, server["id"], "waiting", "Агент установлен, ожидаем heartbeat")
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            with svc.transaction(False) as db:
                online = db.execute("SELECT 1 FROM workers WHERE id=? AND last_heartbeat>=?",
                                    (server["id"], max(started,time.time() - 15))).fetchone()
            if online:
                _set_status(svc, server["id"], "online", "Агент зарегистрирован и на связи")
                return
            time.sleep(2)
        raise RuntimeError("Агент установлен, но heartbeat не поступил за 90 секунд")
    except (OSError, subprocess.SubprocessError, RuntimeError, ValueError) as exc:
        try:
            _set_status(svc, server["id"], "failed", str(exc)[-6000:])
        except Exception:
            return
