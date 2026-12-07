import hashlib
import threading
import unittest
from email.message import Message
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from agent import APIError, Coordinator as AgentAPI, PublicKinescope, SourceError, Worker
from coordinator import Coordinator, Handler, Problem, Server, select_feed
import gallery
import job_deletion
import stream_download


class Page(BytesIO):
    def __init__(self, content=b"", *, status=200, location=None):
        super().__init__(content)
        self.status = self.code = status
        self.msg = "Test response"
        self.headers = Message()
        self.headers["Content-Type"] = "text/html; charset=utf-8"
        if location is not None:
            self.headers["Location"] = location

    def info(self):
        return self.headers


class PublicFeedTest(unittest.TestCase):
    def test_parser_requires_video_evidence_and_explicit_download(self):
        source = PublicKinescope()
        html = (b'<meta property="og:type" content="video.other">'
                b'<meta property="og:title" content="Demo">'
                b'<a download href="https://evil.example/f.mp4">Download</a>')
        with patch.object(source.pages, "open", return_value=Page(html)):
            video = source.metadata(42, 2, lambda kind: None, lambda code: None)
        self.assertEqual(video["title"], "Demo")
        self.assertFalse(video["download_allowed"])
        html += b'<a download href="https://cdn.kinescopecdn.net/demo.webm">Download</a>'
        with patch.object(source.pages, "open", return_value=Page(html)):
            video = source.metadata(42, 2, lambda kind: None, lambda code: None)
        self.assertTrue(video["download_allowed"])
        with patch.object(source.pages, "open", return_value=Page(b"<title>Generic page</title>")):
            with self.assertRaises(SourceError) as err:
                source.metadata(42, 2, lambda kind: None, lambda code: None)
        self.assertEqual(err.exception.code, "unrecognized_player_page")

    def test_redirect_failures(self):
        cases = [
            ([Page(status=308)], "failed", "missing_redirect_location"),
            ([Page(status=308, location="//other.example/video")], "failed", "invalid_redirect_target"),
            ([Page(status=308, location="http://kinescope.io/video")], "failed", "invalid_redirect_target"),
            ([Page(status=308, location="/42#back")], "failed", "redirect_loop"),
            ([Page(status=308, location="/video"), Page(status=404)], "not_found", "http_404"),
            ([Page(status=308, location="/video"), Page(status=403)], "forbidden", "http_403"),
            ([Page(status=308, location="/video"), Page(status=429)], "rate_limited", "http_429"),
            ([Page(status=308, location=f"/hop-{i}") for i in range(6)], "failed", "too_many_redirects"),
        ]
        for responses, status, code in cases:
            with self.subTest(code=code):
                permits = []
                with patch("urllib.request.HTTPSHandler.https_open", side_effect=responses) as get:
                    with self.assertRaises(SourceError) as failure:
                        PublicKinescope().metadata(42, 2, permits.append, lambda _: None)
                self.assertEqual((failure.exception.status, failure.exception.code), (status, code))
                self.assertEqual(get.call_count, len(responses))
                self.assertEqual(permits, ["check"] * len(responses))

    def test_ordered_search_and_idempotent_download_queue(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            svc = Coordinator(root / "lab.sqlite")
            self.addCleanup(svc.close)
            job_range = {"from": 42, "to": 45}
            with svc.transaction() as db:
                for wid in ("a", "b"):
                    svc.register(db, {"id":wid, "storage_path":str(root), "public_scan":True, "stream_download":True}, wid)
                job = svc.create_job(db,{"range":job_range,"source_mode":"kinescope_scan","chunk_size":2},"operator")
                jid = job["id"]
                svc.control(db,jid,"start",{},"operator")
                first = svc.lease(db,"a")["chunk"]
                self.assertIsNone(svc.lease(db,"b")["chunk"])
                env = {"chunk_id":first["id"],"attempt":first["attempt"]}
                with self.assertRaises(Problem):
                    svc.worker_op(db,"a","progress",dict(env,external_id=43,status="not_found"))
                worker = Worker(None,None,"a",1,root,2)
                player = Page(b'<meta name="twitter:card" content="player">'
                              b'<meta name="twitter:player" content="https://kinescope.io/embed/video-id">'
                              b'<meta name="twitter:title" content="Test">'
                              b'<a download href="video.webm">Download</a>')
                permits = []
                with patch("urllib.request.HTTPSHandler.https_open",
                           side_effect=[Page(status=308, location="/watch/"),
                                        Page(status=302, location="video/?example=private"), player]) as get:
                    report = worker.process_item(42,first,permits.append,lambda:None,lambda _:None,lambda *_:None)
                target = "https://kinescope.io/watch/video/?example=private"
                self.assertEqual([call.args[0].full_url for call in get.call_args_list],
                                 ["https://kinescope.io/42", "https://kinescope.io/watch/", target])
                self.assertEqual(permits, ["check"] * 3)
                self.assertEqual(report["status"],"found")
                svc.worker_op(db,"a","progress",dict(env,external_id=42,**report))
                svc.worker_op(db,"a","progress",dict(env,external_id=42,**report))
                svc.worker_op(db,"a","progress",dict(env,external_id=43,status="not_found"))
                svc.worker_op(db,"a","complete",env)
                second = svc.lease(db,"b")["chunk"]
                self.assertEqual(second["next_id"],44)
                feed = select_feed(db,{"q":["TEST"]})
                self.assertEqual(feed["total"],1)
                self.assertEqual((feed["items"][0]["external_id"], feed["items"][0]["source_url"]), ("42", target))
                audit = db.execute("SELECT result,external_id,message FROM audit_log WHERE operation='kinescope.redirect'").fetchall()
                self.assertEqual(len(audit), 1)
                self.assertEqual(tuple(audit[0]), ("found", 42,
                    "https://kinescope.io/42 → HTTP 308 → https://kinescope.io/watch/ → HTTP 302 → https://kinescope.io/watch/video/"))
                self.assertEqual(db.execute("SELECT count(*) FROM downloads").fetchone()[0],0)
                selection={"items":[{"job_id":jid,"external_id":"42"}]}
                queued = svc.queue_downloads(db,selection,"operator")
                self.assertEqual(svc.queue_downloads(db,selection,"operator"),queued)
                self.assertEqual(select_feed(db,{})["items"][0]["download_state"],"queued")
            svc.close()

    def test_download_job_rechecks_finding_without_download_link(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            svc = Coordinator(root / "lab.sqlite")
            try:
                with svc.transaction() as db:
                    svc.register(db, {"id":"w","storage_path":str(root),"public_scan":True}, "w")
                    scan = svc.create_job(db, {"range":"[42,42]","source_mode":"kinescope_scan"}, "operator")["id"]
                    svc.control(db,scan,"start",{},"operator")
                    lease = svc.lease(db,"w")["chunk"]
                    env = {"chunk_id":lease["id"],"attempt":lease["attempt"]}
                    svc.worker_op(db,"w","progress",dict(env,external_id=42,status="found",
                        metadata={"title":"Example","download_allowed":False}))
                    svc.worker_op(db,"w","complete",env)

                    selection = {"items":[{"job_id":scan,"external_id":"42"}]}
                    queued = svc.queue_downloads(db,selection,"operator")
                    self.assertEqual(svc.queue_downloads(db,selection,"operator"),queued)
                    self.assertEqual(select_feed(db,{})["items"][0]["download_state"],"queued")
                    self.assertIsNone(svc.lease(db,"w")["chunk"])
                    self.assertTrue(svc.job_summary(db,queued["job_ids"][0])["waiting_for_stream_worker"])
                    svc.control(db,queued["job_ids"][0],"stop",{},"operator")
                    stopped = select_feed(db,{})["items"][0]
                    self.assertEqual((stopped["download_state"],stopped["download_can_retry"]),("stopped",1))
                    self.assertEqual(svc.queue_downloads(db,dict(selection,retry=True),"operator"),queued)
                    svc.heartbeat(db,"w",{"stream_download":True})
                    chunk = svc.lease(db,"w")["chunk"]
                    self.assertEqual(chunk["job_id"],queued["job_ids"][0])

                    worker = Worker(None,None,"w",1,root,2)
                    permits = []
                    page = Page(b'<meta property="og:type" content="video.other">')
                    with patch.object(worker.public_kinescope.pages,"open",return_value=page), \
                         patch.object(stream_download,"available",return_value=True), \
                         patch.object(stream_download,"discover",side_effect=stream_download.StreamError("stream_not_found","skipped")):
                        result = worker.process_item(42,chunk,permits.append,lambda:None,lambda _:None,lambda *_:None)
                    self.assertEqual(permits,["check"])
                    self.assertEqual((result["status"],result["error"]),("skipped","stream_not_found"))
                    env = {"chunk_id":chunk["id"],"attempt":chunk["attempt"]}
                    svc.worker_op(db,"w","progress",dict(env,external_id=42,**result))
                    svc.worker_op(db,"w","complete",env)
                    self.assertEqual(select_feed(db,{})["items"][0]["download_state"],"unavailable")
                    self.assertEqual(db.execute("SELECT count(*) FROM files").fetchone()[0],0)
                    self.assertEqual(svc.queue_downloads(db,dict(selection,retry=True),"operator"),queued)
                    self.assertEqual(select_feed(db,{})["items"][0]["download_state"],"queued")
            finally:
                svc.close()

    def test_queue_all_findings_and_assign_one_download_to_a_specific_worker(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            svc = Coordinator(root / "lab.sqlite")
            try:
                with svc.transaction() as db:
                    for wid in ("scan", "download"):
                        svc.register(db, {"id":wid,"storage_path":str(root),"public_scan":True,
                                         "stream_download":True},wid)
                    scan = svc.create_job(db,{"range":"[200,302]","source_mode":"kinescope_scan","worker_ids":["scan"]},
                                          "operator")["id"]
                    svc.control(db,scan,"start",{},"operator")
                    for _ in range(2):
                        chunk = svc.lease(db,"scan")["chunk"]
                        env = {"chunk_id":chunk["id"],"attempt":chunk["attempt"]}
                        for item in range(chunk["range_start"],chunk["range_end"]+1):
                            svc.worker_op(db,"scan","progress",dict(env,external_id=item,status="found"))
                        svc.worker_op(db,"scan","complete",env)

                    selection = {"items":[{"job_id":scan,"external_id":"200"}],"worker_ids":["download"]}
                    selected = svc.queue_downloads(db,selection,"operator")
                    self.assertEqual(svc.queue_downloads(db,selection,"operator"),selected)
                    first = selected["job_ids"][0]
                    self.assertIsNone(svc.lease(db,"scan")["chunk"])
                    self.assertEqual(svc.lease(db,"download")["chunk"]["job_id"],first)
                    with self.assertRaises(Problem) as conflict:
                        svc.queue_downloads(db,dict(selection,worker_ids=[]),"operator")
                    self.assertEqual(conflict.exception.code,409)

                    self.assertEqual(select_feed(db,{"unqueued":["1"]})["total"],102)
                    queued = svc.queue_downloads(db,{"all":True},"operator")["job_ids"]
                    self.assertEqual(len(queued),102)
                    self.assertNotIn(first,queued)
                    self.assertEqual(svc.queue_downloads(db,{"all":True},"operator"),{"job_ids":[]})
                    self.assertEqual(select_feed(db,{"unqueued":["1"]})["total"],0)
                    self.assertIn(svc.lease(db,"scan")["chunk"]["job_id"],queued)
            finally:
                svc.close()

    def test_verified_file_survives_worker_disconnect(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            worker_root = root / "remote"
            worker_root.mkdir()
            original = Path(__file__).resolve().parents[1] / "fixtures" / "preview.webm"
            payload = original.read_bytes()
            checksum = hashlib.sha256(payload).hexdigest()
            svc = Coordinator(root / "lab.sqlite")
            self.addCleanup(svc.close)
            with svc.transaction() as db:
                svc.register(db,{"id":"w","public_scan":True,"stream_download":True,"storage_path":str(worker_root)},"w")
                scan = svc.create_job(db,{"range":"[42,42]","source_mode":"kinescope_scan"},"operator")["id"]
                svc.control(db,scan,"start",{},"operator")
                lease = svc.lease(db,"w")["chunk"]
                env = {"chunk_id":lease["id"],"attempt":lease["attempt"]}
                svc.worker_op(db,"w","progress",dict(env,external_id=42,status="found",
                    metadata={"title":"Example","download_allowed":True}))
                svc.worker_op(db,"w","complete",env)
                task = svc.queue_downloads(db,{"items":[{"job_id":scan,"external_id":"42"}]},"operator")["job_ids"][0]
                chunk = svc.lease(db,"w")["chunk"]
            with Server(("127.0.0.1",0),Handler) as server:
                server.svc, server.tokens = svc, {"worker-test-token":("agent","w")}
                thread = threading.Thread(target=server.serve_forever)
                thread.start()
                try:
                    api = AgentAPI(f"http://127.0.0.1:{server.server_port}","worker-test-token")
                    with self.assertRaises(APIError) as rejected:
                        api.upload("w",chunk,original,"0"*64)
                    self.assertEqual(rejected.exception.code,422)
                    with svc.transaction(False) as db:
                        self.assertEqual(gallery.listing(db,"",0,10)["total"],0)
                    self.assertEqual(api.upload("w",chunk,original,checksum),{"ok":True})
                    self.assertEqual(api.upload("w",chunk,original,checksum),{"ok":True})
                    api.post("workers/w/complete",{"chunk_id":chunk["id"],"attempt":chunk["attempt"]})
                finally:
                    server.shutdown()
                    thread.join()
            with svc.transaction() as db:
                db.execute("UPDATE workers SET last_heartbeat=0 WHERE id='w'")
                listing=gallery.listing(db,"",0,10)
                self.assertEqual(listing["total"],1)
                media,size=gallery.lookup(db,listing["items"][0]["id"])
                self.assertEqual(media.read_bytes(),payload)
                self.assertEqual(size,len(payload))
                self.assertEqual(select_feed(db,{})["items"][0]["download_state"],"ready")
                self.assertEqual(select_feed(db,{})["items"][0]["source_url"],"https://kinescope.io/42")
                job_deletion.remove(db,svc.job_summary(db,task),svc.central_root)
                self.assertFalse(media.exists())
            svc.close()
