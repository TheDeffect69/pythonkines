"""Kinescope configuration shared by the coordinator and workers."""
import os
import re
import tempfile
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit


PUBLIC_PAGE_REDIRECT_CODES = {301, 302, 303, 307, 308}
PUBLIC_PAGE_REDIRECT_LIMIT = 5


def public_page_url(value):
    if (not isinstance(value, str) or not re.fullmatch(r"[!-~]{1,2048}", value)
            or "\\" in value):
        return None
    try:
        url = urlsplit(value)
    except ValueError:
        return None
    if url.scheme != "https" or url.netloc.lower() not in {"kinescope.io", "kinescope.io:443"}:
        return None
    return urlunsplit(("https", "kinescope.io", url.path or "/", url.query, ""))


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
