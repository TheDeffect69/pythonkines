"""Start the production coordinator without demo services or local agents."""

import ipaddress
import json
import os
import re
import secrets
import subprocess
import sys
from pathlib import Path


PROJECT = Path(__file__).resolve().parent
ROLES = ("admin", "operator", "viewer")


def credentials(directory):
    """Create stable role credentials in the persistent coordinator volume."""
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = directory / "credentials.json"
    if not path.exists():
        values = {role: secrets.token_urlsafe(32) for role in ROLES}
        flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
        with os.fdopen(os.open(path, flags, 0o600), "w", encoding="utf-8") as output:
            json.dump(values, output, indent=2)
            output.write("\n")
    values = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(values, dict) or set(values) != set(ROLES):
        raise ValueError(f"Invalid coordinator credentials file: {path}")
    if any(not isinstance(values[role], str) or not values[role] for role in ROLES):
        raise ValueError(f"Invalid coordinator credentials file: {path}")
    return values, path


def public_host(value):
    value = value.strip()
    try:
        return value, f"IP:{ipaddress.ip_address(value)}"
    except ValueError:
        if not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?", value):
            raise ValueError("LAB_PUBLIC_HOST must be a DNS name or IP address") from None
        return value, f"DNS:{value}"


def tls_files(environment, data):
    configured_cert = environment.get("LAB_TLS_CERT")
    configured_key = environment.get("LAB_TLS_KEY")
    if bool(configured_cert) != bool(configured_key):
        raise ValueError("LAB_TLS_CERT and LAB_TLS_KEY must be configured together")
    if configured_cert:
        return Path(configured_cert), Path(configured_key)

    directory = data / "tls"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    cert = directory / "server.crt"
    key = directory / "server.key"
    if cert.exists() and key.exists():
        return cert, key
    if cert.exists() or key.exists():
        raise ValueError(f"Incomplete TLS material in {directory}")

    host, host_san = public_host(environment.get("LAB_PUBLIC_HOST", "localhost"))
    sans = ["DNS:localhost", "IP:127.0.0.1"]
    if host_san not in sans:
        sans.append(host_san)
    temp_cert = cert.with_suffix(".crt.tmp")
    temp_key = key.with_suffix(".key.tmp")
    try:
        subprocess.run([
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
            "-days", "365", "-subj", f"/CN={host}",
            "-addext", "subjectAltName=" + ",".join(sans),
            "-addext", "basicConstraints=critical,CA:FALSE",
            "-addext", "keyUsage=critical,digitalSignature,keyEncipherment",
            "-addext", "extendedKeyUsage=serverAuth",
            "-keyout", str(temp_key), "-out", str(temp_cert),
        ], check=True, capture_output=True)
        os.chmod(temp_key, 0o600)
        os.chmod(temp_cert, 0o644)
        temp_key.replace(key)
        temp_cert.replace(cert)
    finally:
        temp_key.unlink(missing_ok=True)
        temp_cert.unlink(missing_ok=True)
    return cert, key


def coordinator_command(environment):
    data = Path(environment.get("LAB_DATA_DIR", "/data")).resolve()
    values, credentials_path = credentials(data)
    environment.setdefault("LAB_ADMIN_TOKEN", values["admin"])
    environment.setdefault("LAB_OPERATOR_TOKEN", values["operator"])
    environment.setdefault("LAB_VIEWER_TOKEN", values["viewer"])
    environment.setdefault("LAB_WORKER_TOKENS", "{}")
    environment.setdefault("LAB_KINESCOPE_TOKEN_FILE", str(data / "kinescope.token"))
    environment.setdefault("LAB_KINESCOPE_ONLY", "1")
    cert, key = tls_files(environment, data)
    command = [
        sys.executable, "-u", str(PROJECT / "coordinator.py"),
        "--host", environment.get("LAB_BIND_HOST", "0.0.0.0"),
        "--port", environment.get("LAB_PORT", "8443"),
        "--db", str(data / "lab.sqlite"),
        "--cert", str(cert), "--key", str(key),
    ]
    print(f"Coordinator credentials: {credentials_path}", flush=True)
    print(f"Coordinator TLS certificate: {cert}", flush=True)
    return command


def main():
    command = coordinator_command(os.environ)
    os.execvpe(command[0], command, os.environ)


if __name__ == "__main__":
    main()
