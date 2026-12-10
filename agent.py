"""Worker for the controlled video laboratory fixture. Python standard library only."""
import argparse
import provider_settings
import stream_download
import concurrent.futures
import contextlib
import datetime
import email.utils
import hashlib
import http.client
import ipaddress
import json
import os
import platform
import random
import re
import shutil
import signal
import ssl
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from html.parser import HTMLParser
from pathlib import Path


class Cancelled(Exception):
    pass


class SourceError(Exception):
    def __init__(self, status, code, retry_after=0):
        super().__init__(code)
        self.status = status
        self.code = code
        self.retry_after = retry_after


class DiskUnavailable(SourceError):
    def __init__(self, required_free_bytes):
        super().__init__("retry_wait", "insufficient_disk")
        self.required_free_bytes = required_free_bytes


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class PublicPageRedirectResponse(urllib.request.HTTPRedirectHandler):
    # The caller validates each target and acquires a rate permit before following it.
    def http_error_302(self, req, fp, code, msg, headers):
        return fp

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302


def retry_seconds(header):
    if not header:
        return 0
    try:
        return max(0, int(header))
    except ValueError:
        try:
            return max(0, email.utils.parsedate_to_datetime(header).timestamp() - time.time())
        except (TypeError, ValueError, OverflowError):
            return 0


def delay_for(attempt, retry_after=0):
    return max(retry_after, min(30, 0.25 * 2 ** min(attempt, 16)) + random.uniform(0, 0.2))


def stamp():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def digest(path, cancel, algorithm="sha256"):
    sha = hashlib.new(algorithm, usedforsecurity=False)
    with path.open("rb") as stream:
        while block := stream.read(1024 * 1024):
            cancel()
            sha.update(block)
    return sha.hexdigest()


def confined(root, path):
    if path.is_symlink() or not path.resolve().is_relative_to(root):
        raise SourceError("failed", "unsafe_storage_path")
    return path


def check_disk(root, reserve_bytes, remaining=0):
    if shutil.disk_usage(root).free < reserve_bytes + remaining:
        raise DiskUnavailable(reserve_bytes + remaining)


def save_json(path, record):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            json.dump(record, stream, ensure_ascii=False)
            stream.close()
            temp.replace(path)
        finally:
            stream.close()
            temp.unlink(missing_ok=True)


class Fixture:
    """Use a single operator-configured origin and never follow redirects."""
    def __init__(self, url):
        parsed = urllib.parse.urlsplit(url)
        host = parsed.hostname or ""
        try:
            local = ipaddress.ip_address(host).is_loopback
        except ValueError:
            local = host in {"localhost", "mock"}
        if (not local or parsed.scheme not in {"http", "https"} or parsed.username is not None
                or parsed.password is not None or parsed.query or parsed.fragment or parsed.path not in {"", "/"}):
            raise ValueError("source must be the local lab mock origin")
        self.origin = url.rstrip("/")
        self.http = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())

    def url(self, path):
        target = urllib.parse.urlsplit(urllib.parse.urljoin(self.origin + "/", path))
        base = urllib.parse.urlsplit(self.origin)
        if ((target.scheme, target.netloc) != (base.scheme, base.netloc) or target.fragment
                or not target.path.startswith("/") or "\\" in path):
            raise SourceError("failed", "invalid_download_origin")
        return target.geturl()

    def open(self, path, timeout, headers=None):
        req = urllib.request.Request(self.url(path), headers=headers or {})
        return open_source(self.http, req, timeout)

    def metadata(self, item, timeout, permit, report):
        route = f"/media/{item}"
        permit("check")
        with self.open(route, timeout) as response:
            report(response.status)
            data = read_json(response, 65536)
        if not isinstance(data, dict):
            raise SourceError("failed", "invalid_metadata")
        if data.get("source_url") != f"https://kinescope.io/{item}":
            data["source_url"] = self.url(route)
        return data


def read_json(response, limit):
    raw = response.read(limit + 1)
    if len(raw) > limit:
        raise SourceError("failed", "oversize_metadata")
    return json.loads(raw)


def open_source(opener, req, timeout):
    try:
        return opener.open(req, timeout=timeout)
    except urllib.error.HTTPError as err:
        with err:
            code = err.code
            wait = retry_seconds(err.headers.get("Retry-After"))
        if code in {401, 403}:
            raise SourceError("forbidden", f"http_{code}") from None
        if code == 404:
            raise SourceError("not_found", "http_404") from None
        if code == 429:
            raise SourceError("rate_limited", "http_429", wait) from None
        if code >= 500 or code == 408:
            raise SourceError("retry_wait", f"http_{code}", wait) from None
        raise SourceError("failed", f"http_{code}") from None
    except (urllib.error.URLError, ConnectionError, TimeoutError, http.client.HTTPException):
        raise SourceError("retry_wait", "source_connection") from None


class Kinescope:
    """Access videos in the operator's workspace via the documented Video API."""

    api = "https://api.kinescope.io/v1/videos"
    player_link = re.compile(r"https://kinescope\.io/[A-Za-z0-9-]{1,128}/?")

    def __init__(self, index, token, check_public_pages=False):
        if not token or not token.isascii() or any(not 33 <= ord(c) <= 126 for c in token):
            raise ValueError("LAB_KINESCOPE_TOKEN is required")
        if not isinstance(index, dict) or not all(
            re.fullmatch(r"0|[1-9][0-9]{0,18}", key) and isinstance(value, str)
            and re.fullmatch(r"[a-zA-Z0-9-]{1,80}", value) for key, value in index.items()
        ):
            raise ValueError("Expected a mapping of numeric lab IDs to Kinescope video IDs")
        self.index = index
        self.token = token
        self.check_public_pages = check_public_pages
        self.http = urllib.request.build_opener(NoRedirect())

    def api_json(self, suffix, timeout):
        req = urllib.request.Request(self.api + suffix, headers={"Authorization": "Bearer " + self.token})
        with open_source(self.http, req, timeout) as response:
            return read_json(response, 8 * 1024 * 1024)

    @staticmethod
    def url(link):
        u = urllib.parse.urlsplit(link)
        if (u.scheme != "https" or u.username is not None or u.password is not None or u.fragment
                or u.port not in (None, 443) or not u.hostname
                or not any(u.hostname == d or u.hostname.endswith("." + d)
                           for d in ("kinescope.io", "kinescopecdn.net"))):
            raise SourceError("failed", "invalid_download_origin")
        return link

    def open(self, path, timeout, headers=None):
        req = urllib.request.Request(self.url(path), headers=headers or {})
        return open_source(self.http, req, timeout)

    @staticmethod
    def transfer_size(response, catalog_size):
        """The download CDN can return a different MP4 packaging than the catalog asset."""
        mime = response.headers.get("Content-Type", "").partition(";")[0].strip().lower()
        if mime and not (mime.startswith("video/") or mime in {"application/octet-stream", "binary/octet-stream", "application/mp4"}):
            raise SourceError("failed", "unexpected_download_type")
        if response.status == 206:
            match = re.fullmatch(r"bytes \d+-\d+/(\d{1,19})", response.headers.get("Content-Range", ""))
            if not match:
                raise SourceError("retry_wait", "invalid_content_range")
            return int(match[1])
        length = response.headers.get("Content-Length")
        if length is not None:
            if not re.fullmatch(r"[0-9]{1,19}", length):
                raise SourceError("failed", "invalid_content_length")
            return int(length)
        if getattr(response, "chunked", False) is True:
            # http.client verifies chunk framing and raises IncompleteRead for a truncated transfer.
            return None
        return catalog_size

    def metadata(self, item, timeout, permit, report, *, record=None, project_id=None):
        if project_id is not None:
            if record is None:
                raise SourceError("skipped", "outside_workspace_catalog")
            if (not isinstance(record, dict) or not isinstance(project_id, str)
                    or not re.fullmatch(r"[A-Za-z0-9-]{1,80}", project_id) or record.get("project_id") != project_id
                    or not isinstance(record.get("video_id"), str)
                    or not re.fullmatch(r"[A-Za-z0-9-]{1,80}", record["video_id"])):
                raise SourceError("failed", "invalid_workspace_record")
            video_id = record["video_id"]
        else:
            video_id = self.index.get(str(item))
        if video_id is None:  # Legacy numeric-index jobs only.
            if not self.check_public_pages:
                raise SourceError("skipped", "outside_workspace_index")
            page = f"https://kinescope.io/{item}"
            permit("check")
            with self.open(page, timeout) as response:
                report(response.status)
            return dict(id=item, source_url=page, title="", download_allowed=False)
        permit("check")
        video = self.api_json("/" + video_id, timeout)["data"]
        report(200)
        if not isinstance(video, dict) or video.get("id") != video_id:
            raise SourceError("failed", "unexpected_video_id")
        if project_id is not None and video.get("project_id") != project_id:
            raise SourceError("skipped", "video_outside_project")
        page = video.get("play_link") or ""
        if (page or project_id is None) and (not isinstance(page, str) or not self.player_link.fullmatch(page)):
            raise SourceError("failed", "invalid_player_url")
        if project_id is None:
            permit("check")
            with self.open(page, timeout) as response:
                report(response.status)
        info = dict(id=item, source_url=page, title=video["title"], download_allowed=False,
                    video_id=video_id, project_id=project_id or video.get("project_id"))
        assets = [a for a in (video.get("assets") or []) if isinstance(a, dict) and a.get("download_link")]
        if video.get("status") == "done" and assets:
            asset = next((a for a in assets if a.get("quality") == "original"), assets[0])
            mime = {"mp4":"video/mp4", "webm":"video/webm", "mov":"video/quicktime", "ts":"video/mp2t"}
            info.update(download_allowed=True, download_url=self.url(asset["download_link"]),
                        size=asset["file_size"], md5=asset.get("md5"),
                        mime_type=mime.get(asset.get("filetype"), "application/octet-stream"))
        return info


class PublicVideoPage(HTMLParser):
    def __init__(self):
        super().__init__()
        self.meta = {}
        self.download_links = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        key = attrs.get("property") or attrs.get("name")
        if tag == "meta" and key and attrs.get("content"):
            self.meta.setdefault(key.lower(), attrs["content"])
        if tag == "a" and "download" in attrs and attrs.get("href"):
            self.download_links.append(attrs["href"])


class PublicKinescope(Kinescope):
    """Read metadata from standard public player pages."""

    def __init__(self):
        self.http = urllib.request.build_opener(NoRedirect())
        self.pages = urllib.request.build_opener(PublicPageRedirectResponse())

    def read_page(self, page, timeout, permit, report, on_redirect):
        visited = {page}
        while True:
            permit("check")
            request = urllib.request.Request(page, headers={"Accept": "text/html"})
            with open_source(self.pages, request, timeout) as response:
                report(response.status)
                if response.status not in provider_settings.PUBLIC_PAGE_REDIRECT_CODES:
                    if response.status != 200 or response.headers.get_content_type() != "text/html":
                        raise SourceError("failed", "unexpected_page_type")
                    content = response.read(2 * 1024 * 1024 + 1)
                    if len(content) > 2 * 1024 * 1024:
                        raise SourceError("failed", "page_too_large")
                    return page, content, response.headers.get_content_charset() or "utf-8"
                if len(visited) > provider_settings.PUBLIC_PAGE_REDIRECT_LIMIT:
                    raise SourceError("failed", "too_many_redirects")
                location = response.headers.get("Location")
                if not location:
                    raise SourceError("failed", "missing_redirect_location")
                try:
                    # Resolve relative paths only after rejecting malformed header values.
                    if not re.fullmatch(r"[!-~]{1,2048}", location) or "\\" in location:
                        raise ValueError
                    target = provider_settings.public_page_url(urllib.parse.urljoin(page, location))
                except ValueError:
                    target = None
                if not target:
                    raise SourceError("failed", "invalid_redirect_target")
                if target in visited:
                    raise SourceError("failed", "redirect_loop")
                if on_redirect is not None:
                    on_redirect(response.status, target)
                visited.add(target)
                page = target

    def metadata(self, item, timeout, permit, report, *, on_redirect=None):
        page, content, encoding = self.read_page(f"https://kinescope.io/{item}", timeout, permit, report, on_redirect)
        parser = PublicVideoPage()
        try:
            parser.feed(content.decode(encoding, errors="replace"))
            parser.close()
        except LookupError:
            raise SourceError("failed", "unknown_page_encoding") from None
        twitter_player = provider_settings.public_page_url(parser.meta.get("twitter:player"))
        twitter_video = (parser.meta.get("twitter:card", "").lower() == "player"
                         and twitter_player and re.fullmatch(r"/embed/[A-Za-z0-9_-]{1,128}/?",
                                                            urllib.parse.urlsplit(twitter_player).path))
        if not (twitter_video or parser.meta.get("og:type", "").lower() in {"video", "video.other", "video.movie", "video.episode"}
                or any(parser.meta.get(key) for key in ("og:video", "og:video:url", "og:video:secure_url"))):
            raise SourceError("failed", "unrecognized_player_page")
        data = {"id": item, "source_url": page, "title": parser.meta.get("og:title") or parser.meta.get("twitter:title", ""),
                "download_allowed": False}
        mime_types = {".mp4":"video/mp4", ".webm":"video/webm", ".mov":"video/quicktime"}
        for href in parser.download_links:
            if len(href) > 4096:
                continue
            try:
                link = self.url(urllib.parse.urljoin(page, href))
                mime = mime_types.get(Path(urllib.parse.urlsplit(link).path).suffix.lower())
            except (SourceError, ValueError):
                continue
            if mime:
                data.update(download_allowed=True, download_url=link, mime_type=mime, size=0, sha256=None)
                break
        return data


def download(source, route, item_id, expected_size, expected_hash, root, timeout,
             reserve, permit, cancel, on_bytes=lambda n: None, on_start=lambda status, offset: None,
             mime_type="video/mp4", hash_type="sha256", *, shared_worker=None):
    """Return a verified final file; an interrupted stream leaves a recoverable .part."""
    if type(item_id) is not int or item_id < 0 or type(expected_size) is not int or expected_size < 0:
        raise SourceError("failed", "invalid_metadata")
    length = {"sha256":64,"md5":32}.get(hash_type)
    if not length or (expected_hash is not None and (not isinstance(expected_hash, str)
            or not re.fullmatch(r"[0-9a-fA-F]{%d}" % length, expected_hash))):
        raise SourceError("failed", "invalid_checksum")
    if expected_hash is not None:
        expected_hash = expected_hash.lower()
    root = Path(root).resolve()
    relative_folder = Path(str(item_id)[:3]) / str(item_id)
    folder = confined(root, root / relative_folder)
    staging = confined(root, root / ".partial" / shared_worker / relative_folder) if shared_worker else folder
    staging.mkdir(parents=True, exist_ok=True)
    suffix = {"video/mp4":"mp4", "video/webm":"webm", "video/quicktime":"mov", "video/mp2t":"ts"}.get(mime_type, "bin")
    target = confined(root, folder / ("video." + suffix))
    part = confined(root, staging / ("video." + suffix + ".part"))

    def valid(path, *, before_request=False):
        size_is_hint = before_request and isinstance(source, Kinescope)
        return (expected_hash is not None and (size_is_hint or path.stat().st_size == expected_size)
                and digest(path, cancel, hash_type) == expected_hash)

    def publish():
        if not shared_worker:
            part.replace(target)
            return target
        # Directory rename publishes a single complete file even across lease owners.
        # An existing non-empty destination cannot be replaced by this rename.
        folder.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".ready-", dir=staging) as prepared:
            prepared = Path(prepared)
            part.replace(prepared / target.name)
            try:
                prepared.rename(folder)
            except OSError:
                if not folder.is_dir():
                    (prepared / target.name).replace(part)
                    raise
                if not target.is_file() or not valid(target):
                    raise SourceError("failed", "published_asset_changed") from None
        return target

    if target.is_file() and valid(target, before_request=True):
        if shared_worker:
            part.unlink(missing_ok=True)
        return target
    if shared_worker and folder.exists() and expected_hash is not None:
        raise SourceError("failed", "published_asset_changed")
    cancel()
    # A full, valid .part may remain after a process stops just before rename.
    if part.exists() and part.stat().st_size >= expected_size:
        if valid(part, before_request=True):
            expected_size = part.stat().st_size
            return publish()
        part.unlink()
    offset = part.stat().st_size if expected_hash is not None and part.exists() else 0
    transfer_hash = hashlib.sha256() if expected_hash is None else None
    check_disk(root, reserve, expected_size - offset)
    permit("download")
    cancel()
    try:
        try:
            response = source.open(route, timeout, {"Range": f"bytes={offset}-"} if offset else {})
        except SourceError as err:
            if offset and err.code == "http_416":
                part.unlink(missing_ok=True)
                raise SourceError("retry_wait", "range_rejected") from None
            raise
        with response:
            if isinstance(source, Kinescope):
                expected_size = source.transfer_size(response, expected_size)
            if response.status == 206:
                actual = response.headers.get("Content-Range", "")
                if actual != f"bytes {offset}-{expected_size - 1}/{expected_size}":
                    part.unlink(missing_ok=True)
                    raise SourceError("retry_wait", "invalid_content_range")
            elif response.status == 200:
                offset = 0
            else:
                raise SourceError("failed", "unexpected_download_status")
            on_start(response.status, offset)
            if expected_size is not None:
                check_disk(root, reserve, max(0, expected_size-offset))
            with part.open("ab" if offset else "wb") as out:
                received = offset
                while True:
                    cancel()
                    data = response.read(65536)
                    if not data:
                        break
                    received += len(data)
                    if expected_size is not None and received > expected_size:
                        raise SourceError("failed", "oversize_response")
                    check_disk(root, reserve, len(data))
                    out.write(data)
                    if transfer_hash is not None:
                        transfer_hash.update(data)
                    on_bytes(len(data))
                out.flush()
                os.fsync(out.fileno())
            if expected_size is None:
                expected_size = received
    except (ConnectionError, TimeoutError, http.client.HTTPException):
        raise SourceError("retry_wait", "interrupted_download") from None
    if part.stat().st_size < expected_size:
        raise SourceError("retry_wait", "short_download")
    if transfer_hash is not None:
        expected_hash = transfer_hash.hexdigest()
        hash_type = "sha256"
    if not valid(part):
        part.unlink(missing_ok=True)
        raise SourceError("retry_wait", "checksum_mismatch")
    cancel()
    return publish()

class APIError(Exception):
    def __init__(self, code):
        super().__init__(f"coordinator_http_{code}")
        self.code = code


class Coordinator:
    def __init__(self, origin, token):
        url = urllib.parse.urlsplit(origin)
        if url.scheme not in {"http", "https"} or not url.hostname or url.username or url.password:
            raise ValueError("invalid coordinator origin")
        if url.scheme == "http" and url.hostname not in {"127.0.0.1", "::1", "localhost"}:
            raise ValueError("remote coordinator requires HTTPS")
        self.origin = origin.rstrip("/")
        handlers=[urllib.request.ProxyHandler({}),NoRedirect()]
        ca_file=os.getenv("LAB_COORDINATOR_CA_FILE")
        if ca_file:
            context=ssl.create_default_context()
            context.load_verify_locations(cafile=ca_file)
            handlers.append(urllib.request.HTTPSHandler(context=context))
        self.http = urllib.request.build_opener(*handlers)
        self.token = token
        self.coordinator_timeouts = 0
        self.counter_lock = threading.Lock()

    def post(self, path, body):
        req = urllib.request.Request(self.origin + "/api/" + path,
                                     json.dumps(body).encode(),
                                     {"Content-Type": "application/json",
                                      "Authorization": "Bearer " + self.token})
        return self.request(req)

    def upload(self, worker, chunk, path, checksum, details=None):
        query=urllib.parse.urlencode({"chunk_id":chunk["id"],"attempt":chunk["attempt"]})
        with path.open("rb") as stream:
            headers = {"Authorization":"Bearer "+self.token,"Content-Length":str(path.stat().st_size),
                       "X-Content-SHA256":checksum,"X-Video-Suffix":path.suffix}
            if details:
                headers.update({"X-Video-Duration-Ms":str(details["duration_ms"]),
                                "X-Video-Height":str(details["height"])})
            req=urllib.request.Request(f"{self.origin}/api/workers/{worker}/media?{query}", stream, headers, method="PUT")
            return self.request(req,timeout=60)

    def request(self, req, timeout=12):
        try:
            with self.http.open(req, timeout=timeout) as resp:
                return json.load(resp)
        except urllib.error.HTTPError as err:
            with err:
                raise APIError(err.code) from None
        except (OSError, http.client.HTTPException) as error:
            if isinstance(error, TimeoutError) or isinstance(getattr(error, "reason", None), TimeoutError):
                with self.counter_lock:
                    self.coordinator_timeouts += 1
            raise APIError(503) from None


class Monitor:
    def __init__(self, root):
        self.root = root
        self.start = self.last = time.monotonic()
        self.last_bytes = self.last_count = 0
        self.lock = threading.Lock()
        self.items = {}
        self.stats = dict(bytes_downloaded=0, processed=0, found=0, errors=0, retries=0, http_requests=0)
        self.codes = {}
        self.cpu = None
        self.durations = {"check": [0, 0.0], "download": [0, 0.0]}

    def update(self, item, **fields):
        with self.lock:
            self.items.setdefault(item, {"external_id": item}).update(fields)

    def finish(self, item, status):
        with self.lock:
            self.items.pop(item, None)
            if status:
                self.stats["processed"] += 1
                self.stats["errors"] += int(status == "failed")

    def add(self, key, value=1):
        with self.lock:
            self.stats[key] += value

    def timing(self, kind, elapsed):
        with self.lock:
            self.durations[kind][0] += 1
            self.durations[kind][1] += elapsed

    def http_status(self, code):
        with self.lock:
            self.codes[str(code)] = self.codes.get(str(code), 0) + 1

    def bytes(self, item, n):
        with self.lock:
            self.stats["bytes_downloaded"] += n
            self.items[item]["bytes"] = self.items[item].get("bytes", 0) + n

    def snapshot(self):
        now = time.monotonic()
        disk = shutil.disk_usage(self.root)
        with self.lock:
            rows = [x.copy() for x in self.items.values()]
            values = dict(self.stats, http_statuses=dict(self.codes), active_items=rows,
                          active_checks=sum(x.get("status") == "checking" for x in rows),
                          active_downloads=sum(x.get("status") in {"downloading","assembling","transferring"} for x in rows),
                          total_space_gb=disk.total/2**30, free_space_gb=disk.free/2**30,
                          uptime_seconds=now-self.start)
            elapsed = max(now-self.last, 0.001)
            values["download_bytes_per_second"] = (values["bytes_downloaded"] - self.last_bytes) / elapsed
            values["processed_per_second"] = (values["processed"] - self.last_count) / elapsed
            for kind, (count, total) in self.durations.items():
                values["avg_" + kind + "_seconds"] = total/count if count else 0
            self.last = now
            self.last_bytes = values["bytes_downloaded"]
            self.last_count = values["processed"]
        if hasattr(os, "getloadavg"):
            values["load_average"] = os.getloadavg()[0]
        if platform.system() == "Linux":
            self.linux_stats(values)
        elif platform.system() == "Windows":
            self.windows_stats(values)
        return values

    def windows_stats(self, values):
        try:
            import psutil
        except ImportError:
            self.windows_base_stats(values)
            return
        memory = psutil.virtual_memory()
        values.update(cpu_percent=psutil.cpu_percent(), ram_total_bytes=memory.total,
                      ram_used_bytes=memory.total-memory.available, swap_used_bytes=psutil.swap_memory().used,
                      load_average=psutil.getloadavg()[0])
        disk = psutil.disk_io_counters()
        if disk is not None:
            values.update(disk_read_bytes=disk.read_bytes, disk_write_bytes=disk.write_bytes)
        network = psutil.net_io_counters()
        if network is not None:
            values.update(network_rx_bytes=network.bytes_recv, network_tx_bytes=network.bytes_sent)
        process = psutil.Process()
        with contextlib.suppress(psutil.Error):
            values["open_files"] = len(process.open_files())
        with contextlib.suppress(psutil.Error):
            values["active_connections"] = sum(entry.status == psutil.CONN_ESTABLISHED
                                                for entry in process.net_connections(kind="tcp"))

    def windows_base_stats(self, values):
        import ctypes
        from ctypes import wintypes

        class MemoryStatus(ctypes.Structure):
            _fields_ = [("length", wintypes.DWORD), ("load", wintypes.DWORD)] + [
                (field, ctypes.c_ulonglong) for field in ("ram", "free_ram", "commit", "free_commit",
                                                         "virtual", "free_virtual", "extended")]

        kernel = ctypes.windll.kernel32
        mem = MemoryStatus()
        mem.length = ctypes.sizeof(mem)
        if kernel.GlobalMemoryStatusEx(ctypes.byref(mem)):
            values.update(ram_total_bytes=mem.ram, ram_used_bytes=mem.ram-mem.free_ram,
                          commit_used_bytes=mem.commit-mem.free_commit)
        idle, system, user = (wintypes.FILETIME() for _ in range(3))
        if kernel.GetSystemTimes(ctypes.byref(idle), ctypes.byref(system), ctypes.byref(user)):
            def ticks(ft):
                return (ft.dwHighDateTime << 32) + ft.dwLowDateTime
            total, idle_ticks = ticks(system)+ticks(user), ticks(idle)
            if self.cpu and total > self.cpu[0]:
                values["cpu_percent"] = round(100*(1-(idle_ticks-self.cpu[1])/(total-self.cpu[0])), 1)
            self.cpu = (total, idle_ticks)

    def linux_stats(self, values):
        with contextlib.suppress(OSError, IndexError, ValueError):
            ticks = [int(x) for x in Path("/proc/stat").read_text().splitlines()[0].split()[1:9]]
            total, idle = sum(ticks), sum(ticks[3:5])
            if self.cpu and total > self.cpu[0]:
                values["cpu_percent"] = round(100*(1-(idle-self.cpu[1])/(total-self.cpu[0])), 1)
            self.cpu = (total, idle)
        with contextlib.suppress(OSError, KeyError, ValueError):
            mem = dict((k.rstrip(":"), int(v)*1024) for k, v, *_ in
                       (row.split() for row in Path("/proc/meminfo").read_text().splitlines()))
            values.update(ram_total_bytes=mem["MemTotal"], ram_used_bytes=mem["MemTotal"]-mem["MemAvailable"],
                          swap_used_bytes=mem["SwapTotal"]-mem["SwapFree"])
        with contextlib.suppress(OSError, IndexError, ValueError):
            devices = [line.split(":")[1].split() for line in Path("/proc/net/dev").read_text().splitlines()[2:]]
            values.update(network_rx_bytes=sum(int(d[0]) for d in devices),
                          network_tx_bytes=sum(int(d[8]) for d in devices))
        with contextlib.suppress(OSError, IndexError, ValueError):
            disks = [row.split() for row in Path("/proc/diskstats").read_text().splitlines()]
            disks = [d for d in disks if (Path("/sys/block") / d[2]).is_dir() and not d[2].startswith("loop")]
            values.update(disk_read_bytes=512*sum(int(d[5]) for d in disks),
                          disk_write_bytes=512*sum(int(d[9]) for d in disks))
        with contextlib.suppress(OSError):
            values["open_files"] = len(list(Path("/proc/self/fd").iterdir()))
            values["active_connections"] = sum(row.split()[3] == "01" for f in ["tcp", "tcp6"] for row in
                                               (Path("/proc/net")/f).read_text().splitlines()[1:])


class Worker:
    def __init__(self, api, source, worker_id, threads, root, heartbeat, max_connections=512,
                 worker_rps=0, check_rps=0, download_rps=0, *, shared_storage=False, provider_file=None):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", worker_id) or not 1 <= threads <= 512 or heartbeat <= 0:
            raise ValueError("invalid worker settings")
        if min(worker_rps, check_rps, download_rps) < 0 or not 1 <= max_connections <= 512:
            raise ValueError("invalid worker limits")
        self.max_connections = max_connections
        self.rates = {"all": worker_rps, "check": check_rps, "download": download_rps}
        self.rate_lock = threading.Lock()
        self.next_allowed = dict.fromkeys(self.rates, 0.0)
        self.api, self.source = api, source
        self.provider_file = provider_file or os.getenv("LAB_KINESCOPE_TOKEN_FILE")
        workspace_token = provider_settings.current_token(self.provider_file)
        self.kinescope = source if isinstance(source, Kinescope) else (
            Kinescope({}, workspace_token) if workspace_token else None)
        self.public_kinescope = PublicKinescope()
        self.id, self.threads, self.interval = worker_id, threads, heartbeat
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.shared_storage = shared_storage
        self.metrics = Monitor(self.root)
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.active = None
        self.required_free_bytes = 0
        self.next_storage_check = 0.0
        self.storage_writable = False

    def post(self, action, data):
        return self.api.post("workers/" + self.id + "/" + action, data)

    def refresh_provider(self):
        if self.provider_file:
            token = provider_settings.current_token(self.provider_file)
            if token and (self.kinescope is None or self.kinescope.token != token):
                if isinstance(self.source, Kinescope):
                    self.source = Kinescope(self.source.index, token, self.source.check_public_pages)
                    self.kinescope = self.source
                else:
                    self.kinescope = Kinescope({}, token)
            elif not token and not isinstance(self.source, Kinescope):
                self.kinescope = None

    def heartbeat(self):
        self.refresh_provider()
        with self.lock:
            active = self.active
        payload = dict(metrics=self.metrics.snapshot(), workspace_kinescope=self.kinescope is not None,
                       stream_download=stream_download.available())
        now = time.monotonic()
        if now >= self.next_storage_check:
            try:
                jobs = confined(self.root, self.root / "jobs")
                jobs.mkdir(exist_ok=True)
                # Check the directory used for downloads, including inherited ACLs.
                with tempfile.TemporaryDirectory(prefix=".write-test-", dir=jobs) as tmp:
                    (Path(tmp) / "probe").write_bytes(b"ok")
                self.storage_writable = True
            except (OSError, SourceError):
                self.storage_writable = False
            self.next_storage_check = now + 30
        payload["metrics"]["storage_writable"] = self.storage_writable
        with self.lock:
            free_bytes = round(payload["metrics"]["free_space_gb"] * 2**30)
            if free_bytes >= self.required_free_bytes:
                self.required_free_bytes = 0
            payload["metrics"]["disk_blocked"] = bool(self.required_free_bytes)
        payload["metrics"]["coordinator_timeouts"] = getattr(self.api, "coordinator_timeouts", 0)
        if active:
            payload.update(active[0])
        res = self.post("heartbeat", payload)
        with self.lock:
            if res.get("threads") is not None:
                self.threads = max(1, min(512, int(res["threads"])))
            if active and self.active is active and res.get("action") == "stop":
                active[1].set()

    def heartbeat_loop(self):
        while not self.stop.wait(self.interval):
            try:
                self.heartbeat()
            except APIError as err:
                if err.code in {401, 403, 404, 409, 410}:
                    with self.lock:
                        if self.active:
                            self.active[1].set()

    def run(self):
        beat = None
        try:
            registered = False
            while not self.stop.is_set():
                try:
                    if not registered:
                        self.api.post("workers/register", dict(id=self.id, name=self.id, threads=self.threads,
                                          storage_path=str(self.root), version="1.0",
                                          workspace_kinescope=self.kinescope is not None, public_scan=True,
                                          stream_download=stream_download.available()))
                        self.heartbeat()
                        registered = True
                        if beat is None:
                            beat = threading.Thread(target=self.heartbeat_loop, daemon=True)
                            beat.start()
                    lease = self.post("lease", {}).get("chunk")
                    if lease:
                        self.run_chunk(lease)
                    else:
                        self.stop.wait(min(1, self.interval))
                except APIError as err:
                    if err.code in {401, 403}:
                        raise
                    if err.code == 404:
                        registered = False
                    self.stop.wait(min(2, self.interval))
        finally:
            self.stop.set()
            if beat:
                beat.join(timeout=13)

    def run_chunk(self, chunk):
        self.refresh_provider()
        envelope = {"chunk_id": chunk["id"], "attempt": chunk["attempt"]}
        cancel_event = threading.Event()
        failure_report = {"error": "lease_interrupted"}
        self.threads = max(1, min(512, int(chunk.get("threads", self.threads))))
        with self.lock:
            self.active = (envelope, cancel_event)

        def cancel():
            if self.stop.is_set() or cancel_event.is_set():
                raise Cancelled()

        def pause(seconds):
            deadline = time.monotonic() + seconds
            while time.monotonic() < deadline:
                cancel()
                cancel_event.wait(min(0.2, max(0, deadline-time.monotonic())))
            cancel()

        def call(action, payload):
            while True:
                cancel()
                try:
                    return self.post(action, {**envelope, **payload})
                except APIError as err:
                    if err.code in {401, 403, 404, 409, 410}:
                        cancel_event.set()
                        raise Cancelled() from None
                    if err.code < 500 and err.code != 429:
                        raise
                    pause(0.5)

        def permit(kind, request=call):
            while True:
                # Reserve both limits together. A rejected global request consumes no local slot.
                keys = [key for key in ("all", kind) if self.rates[key]]
                with self.rate_lock if keys else contextlib.nullcontext():
                    local_wait = max((self.next_allowed[k]-time.monotonic() for k in keys), default=0)
                    if local_wait <= 0:
                        reply = request("permit", {"kind": kind})
                        if reply.get("granted"):
                            for key in keys:
                                self.next_allowed[key] = time.monotonic() + 1/self.rates[key]
                            self.metrics.add("http_requests")
                            return
                        local_wait = max(0.01, float(reply.get("wait", 0.1)))
                    else:
                        request("lifecycle", {})
                pause(local_wait)

        def process(item):
            status = None
            seq = 0
            transitions = []
            last_state = None

            def track(state):
                nonlocal seq, last_state
                seq += 1
                last_state = state
                transitions.append({"seq": seq, "status": state})

            def report_call(action, payload):
                nonlocal seq, last_state
                if action == "lifecycle" and not transitions:
                    return {}
                if transitions:
                    payload = {**payload, "external_id": item, "transitions": list(transitions)}
                request_download = (action == "permit" and payload.get("kind") == "download"
                                    and "result_status" not in payload and last_state != "downloading")
                if request_download:
                    payload = {**payload, "external_id": item, "download_seq": seq + 1}
                reply = call(action, payload)
                transitions.clear()
                if request_download and reply.get("granted"):
                    seq += 1
                    last_state = "downloading"
                    self.metrics.update(item, status="downloading")
                return reply

            try:
                report = self.process_item(item, chunk, lambda kind: permit(kind, report_call),
                                           cancel, pause, report_call, track)
                report_call("progress", {"external_id": item, **report})
                status = report["status"]
            except DiskUnavailable as exc:
                # Store this before waking the other futures: a Cancelled result may
                # reach the dispatcher before the future that saw the actual I/O error.
                with self.lock:
                    self.required_free_bytes = max(self.required_free_bytes, exc.required_free_bytes)
                    failure_report["error"] = "insufficient_disk"
                    if transitions and "transitions" not in failure_report:
                        failure_report.update(external_id=item, transitions=list(transitions))
                cancel_event.set()
                raise
            except BaseException:
                cancel_event.set()
                raise
            finally:
                self.metrics.finish(item, status)

        try:
            skip = set(chunk.get("skip_ids", []))
            pending = iter(i for i in range(chunk.get("next_id", chunk["range_start"]), chunk["range_end"]+1)
                           if i not in skip)
            with concurrent.futures.ThreadPoolExecutor(max_workers=512) as pool:
                futures = set()
                exhausted = False
                while not exhausted or futures:
                    cancel()
                    parallelism = 1 if chunk.get("source_mode") == "kinescope_scan" else self.threads
                    while not exhausted and len(futures) < min(parallelism, self.max_connections):
                        item = next(pending, None)
                        if item is None:
                            exhausted = True
                        else:
                            futures.add(pool.submit(process, item))
                    if futures:
                        done, _ = concurrent.futures.wait(futures, timeout=0.25,
                                return_when=concurrent.futures.FIRST_COMPLETED)
                        for task in done:
                            task.result()
                        futures.difference_update(done)
            call("complete", {})
        except (Cancelled, APIError, OSError, SourceError):
            cancel_event.set()
            # The coordinator verifies the fencing token even on a failure report.
            with contextlib.suppress(APIError):
                self.post("fail", {**envelope, **failure_report})
        finally:
            with self.lock:
                self.active = None

    def process_item(self, item, chunk, permit, cancel, pause, call, track=lambda state: None):
        meta = {}
        phase = "check"
        mode = chunk.get("source_mode")
        catalog_mode = mode in ("kinescope_project", "kinescope_range")
        if mode in ("kinescope_scan", "kinescope_download"):
            source = self.public_kinescope
        else:
            source = self.kinescope if catalog_mode else self.source
        timeout = float(chunk.get("request_timeout_seconds", 20))
        retries = int(chunk.get("max_retries", 4))
        reserve = int(float(chunk.get("min_free_space_gb", 0)) * 2**30)
        for attempt in range(retries + 1):
            cancel()
            try:
                if mode == "kinescope_download":
                    phase = "check"
                    track("checking")
                    self.metrics.update(item, status="checking", bytes=0, size=None, segments_done=0, segments_total=0)
                    page = provider_settings.public_page_url(chunk.get("source_url"))
                    if not page or urllib.parse.urlsplit(page).path.rstrip("/") == f"/{item}":
                        page = source.metadata(item, timeout, permit, self.metrics.http_status)["source_url"]
                    if not stream_download.available():
                        raise stream_download.StreamError("stream_tools_unavailable")
                    manifest = stream_download.discover(page, timeout, permit, cancel)
                    phase = "download"
                    track("found")
                    track("download_queued")
                    self.metrics.add("found")
                    self.metrics.update(item, status="download_queued")
                    self.save_stream(item, chunk, source, manifest, page, timeout, reserve,
                                     permit, cancel, pause, call)
                    return {"status":"completed"}

                if phase == "check":
                    track("checking")
                    self.metrics.update(item, status="checking")
                    started = time.monotonic()
                    if catalog_mode:
                        project = chunk.get("project_id")
                        records = chunk.get("source_records")
                        if not source or not project or not isinstance(records, dict):
                            raise SourceError("failed", "invalid_workspace_lease")
                        data = source.metadata(item, timeout, permit, self.metrics.http_status,
                                               record=records.get(str(item)), project_id=project)
                    elif mode == "kinescope_scan":
                        redirects = []
                        meta = {"redirects": redirects}
                        data = source.metadata(item, timeout, permit, self.metrics.http_status,
                                               on_redirect=lambda code, target: redirects.append((code, target)))
                    elif source is not None:
                        data = source.metadata(item, timeout, permit, self.metrics.http_status)
                    else:
                        raise SourceError("failed", "unsupported_worker_source")
                    self.metrics.timing("check", time.monotonic()-started)
                    if not isinstance(data, dict) or type(data.get("id")) is not int or data["id"] != item:
                        raise SourceError("failed", "invalid_metadata")
                    meta.update(id=item, title=str(data.get("title", ""))[:1024],
                                source_url=data["source_url"], discovered_at=stamp())
                    if catalog_mode:
                        meta.update(video_id=data["video_id"], project_id=data["project_id"])
                    self.metrics.add("found")
                    track("found")
                    if mode == "kinescope_scan":
                        meta["download_allowed"] = data.get("download_allowed") is True
                        return {"status": "found", "metadata": meta}
                    if data.get("download_allowed") is not True:
                        return {"status": "skipped", "metadata": meta}
                    download_url = source.url(data["download_url"])
                    hash_type = "md5" if "md5" in data else "sha256"
                    checksum = data[hash_type]
                    meta.update(download_url=download_url.partition("?")[0], size=data["size"],
                                mime_type=str(data["mime_type"])[:200])
                    phase = "download"
                track("download_queued")
                self.metrics.update(item, status="download_queued", title=meta["title"], bytes=0, size=meta["size"])
                started = time.monotonic()
                def on_start(status, offset):
                    self.metrics.http_status(status)
                    self.metrics.update(item, bytes=offset)
                root = self.root
                if self.shared_storage or catalog_mode or chunk.get("job_storage"):
                    root = confined(self.root, self.root / "jobs" / str(chunk["job_id"]))
                if catalog_mode:
                    root = confined(root, root / "kinescope" / meta["project_id"] / meta["video_id"])
                path = download(source, download_url, item, meta["size"], checksum,
                                root, timeout, reserve, permit, cancel,
                                lambda n: self.metrics.bytes(item, n), on_start, mime_type=meta["mime_type"],
                                hash_type=hash_type, shared_worker=self.id if self.shared_storage else None)
                meta["sha256"] = checksum.lower() if hash_type == "sha256" and checksum else digest(path, cancel)
                meta["size"] = path.stat().st_size
                self.metrics.timing("download", time.monotonic()-started)
                meta.update(downloaded_at=stamp(), worker_id=self.id, storage_path=str(path), status="completed")
                save_json(path.with_name("metadata.json"), meta)
                return {"status": "completed", "metadata": meta,
                        "file": {"storage_path": str(path), "size": meta["size"], "sha256": meta["sha256"]}}
            except (KeyError, TypeError, ValueError, UnicodeError):
                return {"status":"failed", "metadata":meta, "error":"invalid_metadata"}
            except PermissionError:
                self.next_storage_check = 0.0
                return {"status":"failed", "metadata":meta, "error":"storage_permission_denied"}
            except (OSError, http.client.HTTPException) as err:
                if isinstance(err, OSError) and err.errno == 28:
                    raise DiskUnavailable(max(reserve + 1, shutil.disk_usage(self.root).free + 1)) from None
                failure = SourceError("failed" if mode == "kinescope_download" else "retry_wait", "io_interrupted")
            except (SourceError, stream_download.StreamError) as err:
                failure = err
            if failure.code == "insufficient_disk":
                raise failure
            retry = failure.status in {"retry_wait","rate_limited"} and attempt < retries
            if failure.status == "rate_limited":
                track("rate_limited")
            if retry:
                track("retry_wait")
            sent = False
            if failure.code.startswith("http_"):
                status = int(failure.code[5:])
                self.metrics.http_status(status)
                if status == 429 or status >= 500:
                    call("permit", {"kind":phase, "result_status":status, "retry_after":failure.retry_after})
                    sent = True
            if not retry:
                status = failure.status if failure.status not in {"retry_wait","rate_limited"} else "failed"
                return {"status":status, "metadata":meta, "error":failure.code}
            self.metrics.add("retries")
            self.metrics.update(item, status="retry_wait")
            if not sent:
                call("lifecycle", {})
            pause(delay_for(attempt, failure.retry_after))

    def save_stream(self, item, chunk, source, manifest, page, timeout, reserve, permit, cancel, pause, call):
        root = confined(self.root, self.root / "jobs" / str(chunk["job_id"]))
        root.mkdir(parents=True, exist_ok=True)
        check_disk(root, reserve)

        def request(url):
            permit("download")
            response = source.open(stream_download.provider_url(url), timeout,
                                   {"Referer": page.partition("?")[0]})
            self.metrics.http_status(response.status)
            if response.status != 200:
                response.close()
                raise stream_download.StreamError("stream_segment_incomplete", "retry_wait")
            return response

        def retry_resource(operation):
            retries = int(chunk.get("max_retries", 4))
            for attempt in range(retries + 1):
                cancel()
                try:
                    return operation()
                except (SourceError, stream_download.StreamError) as error:
                    if error.code == "insufficient_disk" or error.status not in {"retry_wait", "rate_limited"}:
                        raise
                    if attempt == retries:
                        # The resource has used its retry budget. Keep the error but do not restart the video.
                        raise SourceError("failed", error.code, error.retry_after) from None
                    if error.code.startswith("http_"):
                        status = int(error.code[5:])
                        self.metrics.http_status(status)
                        if status == 429 or status >= 500:
                            call("permit", {"kind":"download", "result_status":status,
                                            "retry_after":error.retry_after})
                    self.metrics.add("retries")
                    pause(delay_for(attempt, error.retry_after))

        with tempfile.TemporaryDirectory(prefix=f".stream-{chunk['attempt']}-", dir=root) as directory:
            staging = Path(directory)
            started = time.monotonic()
            hls = stream_download.HLSDownload(staging, request, cancel, lambda size: check_disk(root, reserve, size),
                lambda size: self.metrics.bytes(item, size),
                lambda done, total: self.metrics.update(item, segments_done=done, segments_total=total),
                retry=retry_resource)
            tracks, expected, audio_expected = hls.localize(manifest)
            self.metrics.timing("download", time.monotonic()-started)
            self.metrics.update(item, status="assembling")
            path, details = stream_download.assemble(staging, tracks, expected, audio_expected, cancel,
                                                      lambda size: check_disk(root, reserve, size), hls.total_bytes)
            checksum = digest(path, cancel)
            self.metrics.update(item, status="transferring")
            for attempt in range(3):
                cancel()
                try:
                    self.api.upload(self.id, chunk, path, checksum, details)
                    return
                except APIError as error:
                    if error.code in (401, 403, 404, 409, 410):
                        raise Cancelled() from None
                    if error.code not in (429, 500, 502, 503, 504) or attempt == 2:
                        raise stream_download.StreamError("stream_transfer_failed") from None
                    pause(delay_for(attempt))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--coordinator", required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument("--kinescope-index", type=Path, default=os.getenv("LAB_KINESCOPE_INDEX"),
                        help="Numeric lab ID to workspace video ID mapping for --source kinescope")
    parser.add_argument("--check-public-pages", action="store_true", default=os.getenv("LAB_CHECK_PUBLIC_PAGES") == "1",
                        help="Check public numeric Kinescope pages outside the workspace index")
    parser.add_argument("--storage", required=True)
    parser.add_argument("--shared-storage", action="store_true", default=os.getenv("LAB_SHARED_STORAGE") == "1",
                        help="Publish once per job and ID on the same volume shared by all workers")
    parser.add_argument("--id", required=True)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--heartbeat", type=float, default=2)
    parser.add_argument("--worker-rps", type=int, default=0, help="local total requests/second; 0 disables this cap")
    parser.add_argument("--check-rps", type=int, default=0)
    parser.add_argument("--download-rps", type=int, default=0)
    parser.add_argument("--max-connections", type=int, default=512)
    args = parser.parse_args()
    token = os.environ.get("LAB_WORKER_TOKEN", "")
    token_file = os.environ.get("LAB_WORKER_TOKEN_FILE")
    if not token and token_file:
        try:
            token = Path(token_file).read_text(encoding="ascii").strip()
        except OSError:
            parser.error("LAB_WORKER_TOKEN_FILE is not readable")
    if not token:
        parser.error("LAB_WORKER_TOKEN or LAB_WORKER_TOKEN_FILE is required")
    if args.source == "kinescope":
        if args.check_public_pages and not args.kinescope_index:
            parser.error("Legacy --check-public-pages requires --kinescope-index")
        index = json.loads(args.kinescope_index.read_text(encoding="utf-8-sig")) if args.kinescope_index else {}
        source = Kinescope(index,provider_settings.current_token(os.getenv("LAB_KINESCOPE_TOKEN_FILE")),args.check_public_pages)
    elif args.source == "kinescope-public":
        source = None
    else:
        source = Fixture(args.source)
    # A running demo supervisor from before the storage upgrade may still
    # pass the original .lab path when it restarts a worker.
    from server_fleet import DEFAULT_STATE, WORKER_NAME, storage_root
    original = Path(args.storage).absolute()
    provider_file = os.getenv("LAB_KINESCOPE_TOKEN_FILE")
    if (original.is_relative_to(DEFAULT_STATE) and WORKER_NAME.fullmatch(args.id)
            and original.name == ("media" if args.shared_storage else args.id)
            and (original.parent / "supervisor.lock").is_file()
            and (original.parent / "lab.sqlite").is_file()):
        args.storage = storage_root(original.parent, args.id, args.shared_storage)
        provider_file = provider_settings.token_file(original.parent)
    elif (not provider_file and WORKER_NAME.fullmatch(args.id)
            and original == storage_root(DEFAULT_STATE, args.id, args.shared_storage)
            and (DEFAULT_STATE / "supervisor.lock").is_file()):
        provider_file = provider_settings.token_file(DEFAULT_STATE)
    worker = Worker(Coordinator(args.coordinator, token), source, args.id,
                    args.threads, args.storage, args.heartbeat, args.max_connections,
                    args.worker_rps, args.check_rps, args.download_rps, shared_storage=args.shared_storage,
                    provider_file=provider_file)
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: worker.stop.set())
    worker.run()


if __name__ == "__main__":
    main()
