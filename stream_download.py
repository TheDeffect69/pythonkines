"""Discover an authorized public HLS recording and assemble local media segments."""
import http.client
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urljoin, urlsplit


MAX_MEDIA_BYTES = 16 * 1024**3
MAX_PLAYLIST_BYTES = 2 * 1024**2
MAX_SEGMENTS = 20000
ATTRIBUTES = re.compile(r'([A-Z0-9-]+)=("[^"]*"|[^,]+)(?:,|$)')
SEGMENT_SUFFIXES = {".ts", ".mp4", ".m4s", ".aac", ".mp3", ".ac3", ".ec3"}
LOCAL_TOOLS = Path(__file__).resolve().parent / ".lab" / "stream-tools"

if os.name == "nt" and (LOCAL_TOOLS / "python").is_dir():
    sys.path.append(str(LOCAL_TOOLS / "python"))


class StreamError(Exception):
    def __init__(self, code, status="failed"):
        super().__init__(code)
        self.code, self.status, self.retry_after = code, status, 0


def browser_binary():
    configured = os.environ.get("LAB_STREAM_BROWSER")
    if configured:
        return shutil.which(configured)
    for name in ("msedge", "chromium", "chromium-browser", "google-chrome"):
        path = shutil.which(name)
        if path:
            return path
    for variable in ("ProgramFiles(x86)", "ProgramFiles"):
        base = os.environ.get(variable)
        if base:
            for executable in ("Microsoft/Edge/Application/msedge.exe", "Google/Chrome/Application/chrome.exe"):
                path = Path(base) / executable
                if path.is_file():
                    return str(path)
    return None


def tools():
    binaries = {}
    for name in ("ffmpeg", "ffprobe"):
        configured = os.environ.get("LAB_" + name.upper())
        local = LOCAL_TOOLS / "bin" / (name + ".exe")
        binaries[name] = (shutil.which(configured) if configured else
                          (str(local) if os.name == "nt" and local.is_file() else shutil.which(name)))
    return binaries


def available():
    return bool(all(tools().values()) and browser_binary() and importlib.util.find_spec("playwright"))


def provider_url(url):
    if len(url) > 8192 or not re.fullmatch(r"[!-~]+", url) or "\\" in url:
        raise StreamError("invalid_stream_origin")
    try:
        parts = urlsplit(url)
        host = parts.hostname or ""
        if (parts.scheme == "https" and parts.port in (None, 443) and parts.username is None
                and not parts.fragment and any(host == domain or host.endswith("." + domain)
                    for domain in ("kinescope.io", "kinescopecdn.net"))):
            return url
    except ValueError:
        pass
    raise StreamError("invalid_stream_origin")


def discover(page_url, timeout, permit, cancel):
    """Observe the first media playlist requested by a fresh public player session."""
    from playwright.sync_api import Error as BrowserError, sync_playwright

    manifest = None
    dash = False
    errors = []
    deadline = time.monotonic() + max(15, min(90, timeout * 3))

    def route_request(route):
        nonlocal manifest, dash
        request = route.request
        if errors or manifest or time.monotonic() >= deadline or request.method not in {"GET", "OPTIONS"}:
            route.abort()
            return
        try:
            url = provider_url(request.url)
        except StreamError:
            route.abort()
            return
        try:
            cancel()
            path = urlsplit(url).path.lower()
            if path.endswith(".mpd"):
                dash = True
                route.abort()
                return
            if path.endswith(".m3u8"):
                manifest = url
                route.abort()
                return
            if request.resource_type in {"font", "image", "media"} or path.endswith((".ts", ".m4s", ".mp4")):
                route.abort()
                return
            permit("check")
            response = route.fetch(max_redirects=0, timeout=1000 * min(8, timeout))
            try:
                content_type = response.headers.get("content-type", "").split(";")[0].strip().lower()
                if content_type in {"application/vnd.apple.mpegurl", "application/x-mpegurl"} and response.ok:
                    manifest = url
                    route.abort()
                elif content_type == "application/dash+xml" and response.ok:
                    dash = True
                    route.abort()
                elif 300 <= response.status < 400:
                    route.abort()
                else:
                    if request.is_navigation_request() and response.status in {401, 403}:
                        errors.append(StreamError("stream_access_denied", "forbidden"))
                    if request.is_navigation_request() and (response.status == 429 or response.status >= 500):
                        errors.append(StreamError("stream_player_timeout", "retry_wait"))
                    route.fulfill(response=response)
            finally:
                response.dispose()
        except BrowserError:
            route.abort()
        except Exception as exc:
            errors.append(exc)
            route.abort()

    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(executable_path=browser_binary(), headless=True,
                timeout=1000 * min(15, timeout), args=["--autoplay-policy=no-user-gesture-required"])
            try:
                context = browser.new_context(service_workers="block")
                context.route("**/*", route_request)
                context.route_web_socket("**/*", lambda socket: socket.close())
                page = context.new_page()
                page.goto(provider_url(page_url), wait_until="commit", timeout=1000 * min(12, timeout))
                while not manifest and not dash and not errors and time.monotonic() < deadline:
                    cancel()
                    for frame in page.frames:
                        try:
                            play = frame.get_by_role("button", name=re.compile(r"^(Play(?: video)?|Воспроизвести(?: видео)?|Смотреть)$", re.I))
                            if play.count() and play.first.is_visible():
                                play.first.click(timeout=400)
                            else:
                                frame.evaluate("""() => {
                                    const video = document.querySelector('video');
                                    if (video && video.paused && (video.currentSrc || video.srcObject)) {
                                        video.muted = true;
                                        video.play().catch(() => {});
                                    }
                                }""")
                        except BrowserError:
                            continue
                    page.wait_for_timeout(250)
            finally:
                browser.close()
    except BrowserError:
        if not errors and not manifest and not dash:
            raise StreamError("stream_player_timeout", "retry_wait") from None
    if errors:
        raise errors[0]
    if manifest:
        return manifest
    if dash:
        raise StreamError("stream_dash_unsupported", "skipped")
    raise StreamError("stream_player_timeout", "retry_wait")


def attributes(line):
    fields = line.partition(":")[2]
    parts = list(ATTRIBUTES.finditer(fields))
    if not parts or parts[0].start() or sum(len(part[0]) for part in parts) != len(fields):
        raise StreamError("invalid_stream_playlist")
    return {part[1]: part[2].strip('"') for part in parts}


class HLSDownload:
    def __init__(self, root, request, cancel, disk, on_bytes, on_progress, retry=None):
        self.root, self.request, self.cancel = root, request, cancel
        self.disk, self.on_bytes, self.on_progress = disk, on_bytes, on_progress
        self.retry = retry if retry is not None else lambda operation: operation()
        self.files = {}
        self.total_bytes = 0

    @staticmethod
    def read_response(response, size):
        try:
            return response.read(size)
        except (OSError, http.client.HTTPException):
            raise StreamError("stream_segment_incomplete", "retry_wait") from None

    def playlist(self, url):
        url = provider_url(url)
        def fetch():
            self.cancel()
            with self.request(url) as response:
                body = self.read_response(response, MAX_PLAYLIST_BYTES + 1)
                length = getattr(response, "headers", {}).get("Content-Length")
                if length is not None and len(body) < int(length) <= MAX_PLAYLIST_BYTES:
                    raise StreamError("stream_segment_incomplete", "retry_wait")
                return body
        body = self.retry(fetch)
        if len(body) > MAX_PLAYLIST_BYTES or not body.startswith(b"#EXTM3U"):
            raise StreamError("invalid_stream_playlist")
        try:
            lines = [line.strip() for line in body.decode("utf-8-sig").splitlines() if line.strip()]
        except UnicodeError:
            raise StreamError("invalid_stream_playlist") from None
        for line in lines:
            if (line.startswith("#EXT-X-SESSION-KEY:") or
                    line.startswith("#EXT-X-KEY:") and attributes(line).get("METHOD") != "NONE"):
                raise StreamError("stream_encrypted", "forbidden")
        return lines

    def select(self, url):
        lines = self.playlist(url)
        variants = [(attributes(line), lines[index + 1]) for index, line in enumerate(lines[:-1])
                    if line.startswith("#EXT-X-STREAM-INF:") and not lines[index + 1].startswith("#")]
        if not variants:
            return [(url, lines, "", {})]
        def preference(variant):
            height = int(variant[0].get("RESOLUTION", "0x0").split("x")[-1])
            return (height <= 1080, height if height <= 1080 else -height,
                    int(variant[0].get("BANDWIDTH", 0)))
        variant, path = max(variants, key=preference)
        video = urljoin(url, path)
        selected = [(video, self.playlist(video), "", variant)]
        group = variant.get("AUDIO")
        if group:
            tracks = [attributes(line) for line in lines if line.startswith("#EXT-X-MEDIA:")]
            audio = [track for track in tracks if track.get("TYPE") == "AUDIO" and track.get("GROUP-ID") == group]
            if not audio:
                raise StreamError("invalid_stream_playlist")
            track = next((track for track in audio if track.get("DEFAULT") == "YES"), audio[0])
            if track.get("URI"):
                path = urljoin(url, track["URI"])
                selected.append((path, self.playlist(path), "audio", track))
        return selected

    def save_resource(self, url):
        url = provider_url(url)
        if url in self.files:
            return self.files[url]
        if len(self.files) >= MAX_SEGMENTS:
            raise StreamError("stream_too_large")
        suffix = Path(urlsplit(url).path).suffix.lower()
        name = f"segment-{len(self.files):05}{suffix if suffix in SEGMENT_SUFFIXES else '.ts'}"
        path = self.root / name
        size = self.retry(lambda: self.write_resource(url, path))
        self.files[url] = name
        self.total_bytes += size
        self.on_bytes(size)
        return name

    def write_resource(self, url, path):
        self.cancel()
        with self.request(url) as response, path.open("wb") as output:
            length = response.headers.get("Content-Length")
            expected = int(length) if length is not None else None
            if expected is not None and (expected <= 0 or self.total_bytes + expected > MAX_MEDIA_BYTES):
                raise StreamError("stream_too_large")
            self.disk(expected or 0)
            written = 0
            while True:
                self.cancel()
                block = self.read_response(response, 256 * 1024)
                if not block:
                    break
                if self.total_bytes + written + len(block) > MAX_MEDIA_BYTES:
                    raise StreamError("stream_too_large")
                self.disk(len(block))
                output.write(block)
                written += len(block)
            if not written or (expected is not None and written != expected):
                raise StreamError("stream_segment_incomplete", "retry_wait")
        return written

    def localize(self, url):
        selected = self.select(url)
        count = 0
        durations = []
        for _, lines, _, _ in selected:
            if "#EXT-X-ENDLIST" not in lines:
                raise StreamError("stream_live_unsupported", "skipped")
            segments = sum(not line.startswith("#") for line in lines)
            duration = sum(float(line.split(":", 1)[1].split(",", 1)[0])
                           for line in lines if line.startswith("#EXTINF:"))
            if not segments or not 0 < duration <= 24 * 3600:
                raise StreamError("invalid_stream_playlist")
            durations.append(duration)
            count += segments
        if count > MAX_SEGMENTS:
            raise StreamError("stream_too_large")
        done = 0
        # Keep only tags needed to replay a finite recording and rewrite every resource to a local file.
        safe_tags = ("#EXTINF:", "#EXT-X-VERSION:", "#EXT-X-TARGETDURATION:", "#EXT-X-MEDIA-SEQUENCE:",
                     "#EXT-X-DISCONTINUITY-SEQUENCE:", "#EXT-X-BYTERANGE:")
        tracks = []
        for base, lines, kind, _ in selected:
            local = ["#EXTM3U"]
            for line in lines:
                self.cancel()
                if line.startswith("#EXT-X-MAP:"):
                    init = attributes(line)
                    name = self.save_resource(urljoin(base, init["URI"]))
                    byte_range = init.get("BYTERANGE")
                    if byte_range and not re.fullmatch(r"[0-9]+(?:@[0-9]+)?", byte_range):
                        raise StreamError("invalid_stream_playlist")
                    local.append(f'#EXT-X-MAP:URI="{name}"' +
                                 (f',BYTERANGE="{byte_range}"' if byte_range else ""))
                elif line.startswith(safe_tags) or line == "#EXT-X-DISCONTINUITY":
                    local.append(line)
                elif not line.startswith("#"):
                    local.append(self.save_resource(urljoin(base, line)))
                    done += 1
                    self.on_progress(done, count)
            path = self.root / f"track-{len(tracks)}.m3u8"
            path.write_text("\n".join([*local, "#EXT-X-ENDLIST", ""]), encoding="utf-8")
            tracks.append((path, kind))
        codecs = selected[0][3].get("CODECS", "").split(",")
        audio_expected = len(tracks) > 1 or any(codec.startswith(("mp4a", "ac-3", "ec-3", "opus")) for codec in codecs)
        return tracks, durations[0], audio_expected


def run_tool(args, root, cancel, timeout):
    with (root / "tool-output").open("w+b") as log:
        with subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.DEVNULL,
                              cwd=root, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)) as proc:
            deadline = time.monotonic() + timeout
            try:
                while proc.poll() is None:
                    cancel()
                    if time.monotonic() >= deadline:
                        raise StreamError("stream_assembly_timeout")
                    time.sleep(0.1)
                if proc.returncode:
                    raise StreamError("stream_assembly_failed")
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
        log.seek(0)
        return log.read(65536)


def assemble(root, tracks, expected, audio_expected, cancel, disk, downloaded):
    binaries = tools()
    if not all(binaries.values()):
        raise StreamError("stream_tools_unavailable")
    disk(downloaded)
    output = root / "video.mp4"
    args = [binaries["ffmpeg"], "-nostdin", "-v", "error"]
    for playlist, _ in tracks:
        args.extend(["-protocol_whitelist", "file", "-i", str(playlist)])
    audio = "1:a:0" if len(tracks) > 1 else "0:a:0?"
    args.extend(["-map", "0:v:0", "-map", audio, "-c", "copy", "-movflags", "+faststart", str(output)])
    run_tool(args, root, cancel, min(1800, max(60, expected / 2)))
    probe = run_tool([binaries["ffprobe"], "-v", "error", "-protocol_whitelist", "file",
                      "-show_entries", "format=duration:stream=codec_type,height,duration",
                      "-of", "json", str(output)], root, cancel, 30)
    try:
        details = json.loads(probe)
        video = next(stream for stream in details["streams"] if stream["codec_type"] == "video")
        audio = next((stream for stream in details["streams"] if stream["codec_type"] == "audio"), None)
        duration = float(details["format"]["duration"])
        tolerance = min(3, max(.5, expected * .01))
        if (not 0 < output.stat().st_size <= MAX_MEDIA_BYTES or
                not 0 < duration or abs(duration - expected) > tolerance or
                float(video.get("duration", duration)) < expected - tolerance or
                audio_expected and (not audio or float(audio.get("duration", duration)) < expected - tolerance)):
            raise ValueError
        return output, {"duration_ms": round(duration * 1000), "height": int(video["height"])}
    except (KeyError, StopIteration, TypeError, ValueError):
        raise StreamError("stream_incomplete_output") from None
