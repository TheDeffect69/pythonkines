"""Remove a job's downloads only from operator-configured local storage mounts."""
import os
import stat
from pathlib import Path, PurePosixPath, PureWindowsPath

from gallery import GalleryError, TYPES, configured_root

MEDIA_NAMES = {"video" + suffix for suffix in TYPES}


def checked_path(root, parts):
    path = root.joinpath(*parts)
    if not parts or any(p in ("", ".", "..") or "/" in p or "\\" in p or ":" in p for p in parts):
        raise GalleryError(409,"Некорректный путь файла задания")
    probe = root
    for part in parts:
        probe = probe / part
        try:
            info = probe.lstat()
        except FileNotFoundError:
            break
        if (stat.S_ISLNK(info.st_mode) or getattr(info,"st_file_attributes",0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
                or probe.is_mount()):
            raise GalleryError(409,"Хранилище содержит ссылку или вложенную точку монтирования")
    if not path.resolve().is_relative_to(root):
        raise GalleryError(409,"Файл находится вне хранилища узла")
    return path


def relative_parts(record):
    base = record["reported_root"]
    parser = PureWindowsPath if PureWindowsPath(base).drive else PurePosixPath
    try:
        return parser(record["storage_path"]).relative_to(parser(base)).parts
    except ValueError:
        raise GalleryError(409,"Путь файла не принадлежит узлу") from None


def remove(db, job, central_root=None):
    jid = job["id"]
    records = db.execute("""SELECT i.job_id,d.worker_id,f.storage_path,f.central,coalesce(f.reported_root,w.storage_path) AS reported_root
        FROM files f JOIN downloads d ON d.id=f.download_id JOIN items i ON i.id=d.item_id
        JOIN workers w ON w.id=d.worker_id""").fetchall()
    writers = {(None if r["central"] else r["worker_id"],r["reported_root"])
               for r in records if r["job_id"]==jid}
    if job["source_mode"]=="kinescope_download":
        if central_root and central_root.is_dir():
            writers.add((None, str(central_root)))
    elif job["job_storage"]:
        writers.update(tuple(r) for r in db.execute("""SELECT DISTINCT h.worker_id,w.storage_path
            FROM item_state_history h JOIN workers w ON w.id=h.worker_id WHERE h.job_id=? AND h.status='downloading'
            UNION SELECT worker_id,storage_path FROM previous_job_storage WHERE job_id=?""",(jid,jid)))
    roots = {}
    files, directories, protected, protected_dirs = set(), set(), set(), set()
    try:
        for wid, reported in writers:
            root = configured_root(wid, reported) if wid else Path(reported)
            if root is None or not root.is_dir():
                raise GalleryError(409,f"Хранилище {wid} недоступно. Подключите его и повторите удаление.")
            roots[wid, reported] = root.resolve(strict=True)
        # Legacy jobs can reference the same physical file, even via different workers.
        for record in records:
            location = (None if record["central"] else record["worker_id"]), record["reported_root"]
            if location not in roots:
                root = configured_root(*location) if location[0] else Path(location[1])
                roots[location] = root.resolve() if root else None
            root = roots[location]
            if root is None:
                continue
            if record["job_id"] != jid:
                path = root.joinpath(*relative_parts(record))
                protected.add(path)
                protected_dirs.add(path.parent)
                continue
            parts = relative_parts(record)
            path = checked_path(root, parts)
            if (path.name not in MEDIA_NAMES or any(p.startswith(".") for p in parts)
                    or (job["job_storage"] or parts[0].lower() == "jobs")
                    and parts[:2] != ("jobs", str(jid))):
                raise GalleryError(409,"Путь загруженного файла не соответствует каталогу задания")
            files.add(path)
            if path.name.startswith("video."):
                files.add(checked_path(root,(*path.parent.relative_to(root).parts,"metadata.json")))

        # Session directories also contain interrupted transfers and unpublished downloads.
        if job["job_storage"]:
            for root in {roots[w] for w in writers}:
                folder = checked_path(root,("jobs",str(jid)))
                try:
                    folder.stat()
                except FileNotFoundError:
                    continue
                def fail(error):
                    raise error
                for parent, subdirs, names in os.walk(folder,onerror=fail):
                    parent = Path(parent)
                    directories.add(parent)
                    for name in (*subdirs,*names):
                        checked_path(root,(*parent.relative_to(root).parts,name))
                    for name in names:
                        if name=="metadata.json" or name.removesuffix(".part") in MEDIA_NAMES:
                            files.add(parent/name)
        for path in files - protected:
            if path.name=="metadata.json" and path.parent in protected_dirs:
                continue
            path.unlink(missing_ok=True)
        for folder in sorted(directories,key=lambda p:len(p.parts),reverse=True):
            if not any(folder.iterdir()):
                folder.rmdir()
    except PermissionError as exc:
        raise GalleryError(409,f"Windows или файловая система отказала в доступе к {exc.filename or 'каталогу задания'}. Проверьте права на изменение и закройте открытое видео, затем повторите удаление.") from exc
    except OSError as exc:
        raise GalleryError(409,"Не удалось удалить файлы задания. Проверьте права на каталог и закройте открытое видео, затем повторите удаление.") from exc

    for entity in ("jobs","range_chunks","files"):
        db.execute(f"UPDATE retired_ids SET last_id=max(last_id,coalesce((SELECT max(id) FROM {entity}),0)) WHERE entity=?", (entity,))
    db.execute("DELETE FROM retry_items WHERE chunk_id IN (SELECT id FROM range_chunks WHERE job_id=?)",(jid,))
    for table in ("item_states","item_state_history","items","range_chunks","job_workers","events"):
        db.execute(f"DELETE FROM {table} WHERE job_id=?", (jid,))
    db.execute("DELETE FROM rate_buckets WHERE key=? OR key LIKE ?",(f"job/{jid}",f"job/{jid}/%"))
    db.execute("DELETE FROM jobs WHERE id=?", (jid,))
