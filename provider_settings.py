"""Kinescope credentials shared by the coordinator and local demo workers."""
import os
import re
import tempfile
from pathlib import Path


def token_file(state):
    return Path(os.environ.get("LAB_KINESCOPE_TOKEN_FILE") or (Path(state) / "kinescope.token"))


def current_token(path):
    if path:
        try:
            return Path(path).read_text(encoding="ascii").strip()
        except FileNotFoundError:
            pass
    return os.environ.get("LAB_KINESCOPE_TOKEN", "")


def save_token(path, token):
    if not isinstance(token, str) or not re.fullmatch(r"[!-~]{1,2048}", token):
        raise ValueError("Введите API-токен без пробелов.")
    output = tempfile.NamedTemporaryFile(dir=path.parent, delete=False, mode="w", encoding="ascii")
    temp = Path(output.name)
    try:
        with output:
            output.write(token)
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)
