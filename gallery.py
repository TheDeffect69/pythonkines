"""Read verified local media with bounded reads and file-scoped playback access."""
import hmac
import json
import os
import re
import ssl
import stat
import time
from http.cookies import CookieError, SimpleCookie
from pathlib import Path

from server_fleet import trusted_storage_root


class GalleryError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


TYPES = {".mp4": "video/mp4", ".webm": "video/webm", ".mov": "video/quicktime",
         ".ts": "video/mp2t", ".bin": "application/octet-stream"}
TITLE = "coalesce(nullif(json_extract(m.data,'$.title'),''),nullif(v.title,''),'Видео ' || i.external_id)"
SOURCE = """ FROM files f JOIN downloads d ON f.download_id=d.id
             JOIN items i ON i.id=d.item_id JOIN workers w ON w.id=d.worker_id
             LEFT JOIN media_metadata m ON m.item_id=i.id
             LEFT JOIN job_videos v ON v.job_id=i.job_id AND v.slot=i.external_id
             WHERE d.status='completed' AND i.status='completed' """
FIELDS = (f"f.id,{TITLE} AS title,f.size,d.worker_id,i.job_id,CAST(i.external_id AS TEXT) AS external_id,"
          "f.storage_path,f.central,coalesce(f.reported_root,w.storage_path) AS reported_root,"
          "json_extract(m.data,'$.duration_ms') AS duration_ms,json_extract(m.data,'$.height') AS height")
LIFETIME = 900


def configured_root(worker_id, reported_root=None):
    trusted = trusted_storage_root(worker_id, reported_root)
    if trusted is None:
        mounts = json.loads(os.getenv("LAB_GALLERY_ROOTS", "{}"))
        trusted = mounts.get(worker_id)
    if not trusted or not Path(trusted).is_absolute():
        return None
    return Path(trusted)


def local_file(record):
    """Translate an agent path into a coordinator-controlled storage mount."""
    from pathlib import PurePosixPath, PureWindowsPath
    trusted = (Path(record["reported_root"]) if "central" in record.keys() and record["central"]
               else configured_root(record["worker_id"],record["reported_root"]))
    if trusted is None:
        return None
    try:
        parser = PureWindowsPath if PureWindowsPath(record["reported_root"]).drive else PurePosixPath
        relative = parser(record["storage_path"]).relative_to(parser(record["reported_root"]))
        if ".." in relative.parts or any(part.startswith(".") for part in relative.parts):
            return None
        root = Path(trusted).resolve(strict=True)
        path = root.joinpath(*relative.parts).resolve(strict=True)
        if not path.is_relative_to(root) or path.suffix.lower() not in TYPES:
            return None
        info = path.stat()
        if stat.S_ISREG(info.st_mode) and info.st_size == record["size"]:
            return path
    except (OSError, ValueError, RuntimeError):
        pass
    return None


def listing(db, query, offset, limit, project_id=None, job_id=None):
    db.create_function("casefold", 1, str.casefold, deterministic=True)
    needle = query.casefold()
    where = SOURCE + f" AND instr(casefold(CAST({TITLE} AS TEXT)),?)>0"
    params = [needle]
    if project_id is not None:
        where += " AND i.job_id IN (SELECT id FROM jobs WHERE project_id=?)"
        params.append(project_id)
    if job_id is not None:
        where += " AND i.job_id=?"
        params.append(job_id)
    total = db.execute("SELECT count(*)" + where, params).fetchone()[0]
    items = []
    for record in db.execute("SELECT " + FIELDS + where + " ORDER BY f.id DESC LIMIT ? OFFSET ?",
                             (*params, limit, offset)):
        entry = {key: record[key] for key in ("id", "title", "size", "worker_id", "job_id", "external_id", "duration_ms", "height")}
        entry["available"] = local_file(record) is not None
        items.append(entry)
    jobs = [dict(r) for r in db.execute("SELECT j.id,j.name,j.project_id FROM jobs j WHERE j.id IN (SELECT DISTINCT i.job_id" + SOURCE + ") ORDER BY j.id DESC")]
    return {"items": items, "total": total, "jobs": jobs}


def lookup(db, file_id):
    record = db.execute("SELECT " + FIELDS + SOURCE + " AND f.id=?", (file_id,)).fetchone()
    path = local_file(record) if record else None
    if path is None:
        raise GalleryError(404, "Файл недоступен в хранилище узла")
    return path, record["size"]


def signature(key, file_id, expiry):
    return hmac.digest(key, f"{file_id}/{expiry}".encode("ascii"), "sha256").hex()


def playback(handler, file_id):
    url = f"/api/gallery/{file_id}/file"
    expiry = int(time.time()) + LIFETIME
    token = f"{expiry}.{signature(handler.server.gallery_key, file_id, expiry)}"
    secure = "; Secure" if isinstance(handler.connection, ssl.SSLSocket) else ""
    handler.playback_cookie = f"lab_play={token}; Path={url}; HttpOnly; SameSite=Strict; Max-Age={LIFETIME}{secure}"
    return {"url": url}


def authorize(handler, file_id):
    cookie = SimpleCookie()
    try:
        cookie.load(handler.headers.get("Cookie", ""))
    except CookieError:
        pass
    if "lab_play" in cookie:
        match = re.fullmatch(r"([0-9]{1,12})\.([a-f0-9]{64})", cookie["lab_play"].value)
        if match and int(match[1]) > time.time() and hmac.compare_digest(
                match[2], signature(handler.server.gallery_key, file_id, match[1])):
            return
    raise GalleryError(401, "Откройте файл из галереи ещё раз")


def byte_range(header, size):
    if header is None:
        return 0, size - 1
    match = re.fullmatch(r"bytes=([0-9]{0,19})-([0-9]{0,19})", header)
    if match and size:
        first, last = match.groups()
        if first:
            lo, hi = int(first), min(int(last), size-1) if last else size-1
        elif last:
            lo, hi = max(0, size-int(last)), size-1
        else:
            return None
        if lo <= hi:
            return lo, hi
    return None


def stream(handler, path, size, download):
    try:
        source = path.open("rb")
    except OSError:
        raise GalleryError(404, "Файл недоступен в хранилище узла") from None
    with source:
        if os.fstat(source.fileno()).st_size != size:
            raise GalleryError(409, "Размер файла изменился")
        header = handler.headers.get("Range")
        bounds = byte_range(header, size)
        if bounds is None:
            handler.send_response(416)
            handler.send_header("Cache-Control", "private, no-store")
            handler.send_header("Content-Range", f"bytes */{size}")
            handler.send_header("Content-Length", "0")
            handler.end_headers()
            return
        lo, hi = bounds
        remaining = hi - lo + 1
        handler.send_response(206 if header else 200)
        handler.send_header("Accept-Ranges", "bytes")
        handler.send_header("Cache-Control", "private, no-store")
        handler.send_header("Content-Type", TYPES[path.suffix.lower()])
        handler.send_header("X-Content-Type-Options", "nosniff")
        handler.send_header("Content-Length", str(remaining))
        if header:
            handler.send_header("Content-Range", f"bytes {lo}-{hi}/{size}")
        if download:
            handler.send_header("Content-Disposition", f'attachment; filename="video{path.suffix.lower()}"')
        handler.end_headers()
        source.seek(lo)
        while remaining:
            chunk = source.read(min(remaining, 256*1024))
            if not chunk:
                handler.close_connection = True
                break
            handler.wfile.write(chunk)
            remaining -= len(chunk)
