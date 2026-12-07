import contextlib
import functools
import io
import subprocess
import threading
import unittest
import urllib.request
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from agent import Coordinator as AgentAPI, Worker
from coordinator import Coordinator, Handler, Server, select_feed
import gallery
import stream_download


class SilentFiles(SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


@contextlib.contextmanager
def serve(server):
    with server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


class StreamTest(unittest.TestCase):
    def test_protected_and_live_playlists_stop_before_segment_requests(self):
        for extra, reason in [
            ('#EXT-X-KEY:METHOD=SAMPLE-AES,URI="https://kinescope.io/key"\n#EXT-X-ENDLIST', "stream_encrypted"),
            ("", "stream_live_unsupported"),
        ]:
            with self.subTest(reason=reason), TemporaryDirectory() as directory:
                requests = []
                playlist = "#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXTINF:2,\npart.ts\n" + extra
                def request(url):
                    requests.append(url)
                    return io.BytesIO(playlist.encode())
                loader = stream_download.HLSDownload(Path(directory), request, lambda:None, lambda _:None,
                                                     lambda _:None, lambda *_:None)
                url = "https://kinescope.io/test.m3u8"
                with self.assertRaises(stream_download.StreamError) as error:
                    loader.localize(url)
                self.assertEqual(error.exception.code, reason)
                self.assertEqual(requests, [url])
        for url in ("http://kinescope.io/a", "https://kinescope.io.example.org/a",
                    "https://localhost/a", "https://name@kinescope.io/a"):
            with self.subTest(url=url), self.assertRaises(stream_download.StreamError):
                stream_download.provider_url(url)

    @unittest.skipUnless(stream_download.available(), "requires Playwright, a Chromium browser, FFmpeg and FFprobe")
    def test_browser_to_gallery_with_separate_audio(self):
        for container in ("mpegts","fmp4"):
            with self.subTest(container=container):
                self.check_browser_to_gallery(container)

    def check_browser_to_gallery(self, container):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            media = root / "media"
            media.mkdir()
            tools = stream_download.tools()
            hls = ["-t", "3", "-f", "hls", "-hls_time", "1", "-hls_list_size", "0"]
            for name, generator, codec in [
                ("video", "testsrc2=size=320x180:rate=10", ["-c:v", "libx264", "-g", "10"]),
                ("audio", "sine=frequency=500:sample_rate=48000", ["-c:a", "aac"]),
            ]:
                init = ["-hls_fmp4_init_filename", name + "-init.mp4"] if container == "fmp4" else []
                subprocess.run([tools["ffmpeg"], "-v", "error", "-f", "lavfi", "-i", generator,
                                *codec, *hls, "-hls_segment_type", container, *init, str(media / (name + ".m3u8"))],
                                cwd=media, check=True, timeout=30, capture_output=True)
            (media / "index.html").write_text("<script>fetch('/master.m3u8').catch(() => {})</script>")
            (media / "master.m3u8").write_text('#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="audio",NAME="Main",'
                'DEFAULT=YES,URI="audio.m3u8"\n#EXT-X-STREAM-INF:BANDWIDTH=500000,RESOLUTION=320x180,AUDIO="audio"\n'
                'video.m3u8\n')
            svc = Coordinator(root / "lab.sqlite")
            try:
                with svc.transaction() as db:
                    svc.register(db, {"id":"w","storage_path":str(root),"public_scan":True,"stream_download":True}, "w")
                    scan = svc.create_job(db, {"range":"[42,42]","source_mode":"kinescope_scan"}, "operator")["id"]
                    svc.control(db,scan,"start",{},"operator")
                    lease = svc.lease(db,"w")["chunk"]
                    env = {"chunk_id":lease["id"],"attempt":lease["attempt"]}
                    svc.worker_op(db,"w","progress",dict(env,external_id=42,status="found",
                        metadata={"title":"Stream test","source_url":"https://kinescope.io/recording"}))
                    svc.worker_op(db,"w","complete",env)
                    selection = {"items":[{"job_id":scan,"external_id":"42"}]}
                    task = svc.queue_downloads(db,selection,"operator")["job_ids"][0]
                    chunk = svc.lease(db,"w")["chunk"]
                    if container == "fmp4":
                        env = {"chunk_id":chunk["id"],"attempt":chunk["attempt"]}
                        svc.worker_op(db,"w","progress",dict(env,external_id=42,status="skipped",error="download_link_unavailable"))
                        svc.worker_op(db,"w","complete",env)
                        self.assertEqual(svc.queue_downloads(db,dict(selection,retry=True),"operator")["job_ids"],[task])
                        chunk = svc.lease(db,"w")["chunk"]
                files = ThreadingHTTPServer(("127.0.0.1",0), functools.partial(SilentFiles,directory=media))
                coordinator = Server(("127.0.0.1",0), Handler)
                coordinator.svc, coordinator.tokens = svc, {"test-worker-token":("agent","w")}
                with serve(files) as fixture, serve(coordinator) as endpoint:
                    worker = Worker(AgentAPI(endpoint,"test-worker-token"),None,"w",1,root,2)
                    discover = stream_download.discover
                    def browser(_page, *args):
                        return discover(fixture + "/index.html", *args)
                    def accept_test_origin(url):
                        self.assertTrue(url.startswith(fixture + "/"), url)
                        return url
                    with patch.object(stream_download,"provider_url",side_effect=accept_test_origin), \
                         patch.object(stream_download,"discover",side_effect=browser), \
                         patch.object(worker.public_kinescope,"open",side_effect=lambda url, timeout, _: urllib.request.urlopen(url,timeout=timeout)):
                        worker.run_chunk(chunk)
                    self.assertGreater(worker.metrics.stats["http_requests"], 7)
                with svc.transaction() as db:
                    db.execute("UPDATE workers SET last_heartbeat=0 WHERE id='w'")
                    feed = select_feed(db,{})["items"][0]
                    self.assertEqual((feed["download_job_id"],feed["download_state"],feed["download_error"]),
                                     (task,"ready",None))
                    entry = gallery.listing(db,"",0,10)["items"][0]
                    self.assertEqual((entry["external_id"],entry["height"]),("42",180))
                    self.assertAlmostEqual(entry["duration_ms"],3000,delta=200)
                    path,_ = gallery.lookup(db,entry["id"])
                    audio = subprocess.check_output([tools["ffprobe"],"-v","error","-select_streams","a",
                        "-show_entries","stream=codec_type","-of","csv=p=0",str(path)],timeout=15)
                    self.assertIn(b"audio",audio)
                    self.assertEqual(db.execute("SELECT count(*) FROM audit_log WHERE operation='stream.download' AND result='completed'").fetchone()[0],1)
                    self.assertEqual(list((root/"jobs"/str(task)).iterdir()),[])
            finally:
                svc.close()
