"""HTTP integration of the persistent demo supervisor, a new worker and media playback."""
import base64
from contextlib import contextmanager
import http.client
from http.cookies import SimpleCookie
import json
from pathlib import Path
import signal
import socket
import tempfile
import threading
import time
import unittest
import uuid
from unittest.mock import patch

import demo


# One original 16x16 VP8 frame in a one-second WebM container.
WEBM = base64.b64decode(
    "GkXfo59ChoEBQveBAULygQRC84EIQoKEd2VibUKHgQJChYECGFOAZ0CDFUmpZp4q17GDD0JATYCD"
    "bGFiV0GDbGFiRImIQI9AAAAAAAAWVK5ro66h14EBc8WBAYOBAYaFVl9WUDjghrCBELqBECPjg4Q7"
    "msoAH0O2dbPngQCjroEAAICQAQCdASoQABAAAUAmJaACdLoAA5gA/vgjb/8bx6Ie8rbz/G+IL2pMAAA="
)


class FleetGalleryTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / "one.webm").write_bytes(WEBM)
        self.manifest = self.root / "catalog.json"
        allowed = {"file":"one.webm", "mime_type":"video/webm", "download_allowed":True}
        self.manifest.write_text(json.dumps({"2":{**allowed,"title":"Blue frame"},
            "3":{**allowed,"title":"Second recording"},"4":{"title":"Private","download_allowed":False}}),
            encoding="utf-8")
        self.state = self.root / "state"
        self.keys = demo.credentials(self.state)
        with socket.socket() as one, socket.socket() as two:
            one.bind(("127.0.0.1",0))
            two.bind(("127.0.0.1",0))
            self.port = one.getsockname()[1]
            self.source_port = two.getsockname()[1]

    @contextmanager
    def running(self):
        args = ["demo.py","--state",str(self.state),"--catalog",str(self.manifest),
                "--port",str(self.port),"--mock-port",str(self.source_port)]
        handlers = {}
        self.errors = []
        def supervise():
            try:
                demo.main()
            except BaseException as exc:
                self.errors.append(exc)
        with patch("sys.argv",args), patch("demo.signal.signal",handlers.__setitem__):
            thread = threading.Thread(target=supervise)
            thread.start()
            try:
                self.wait_for(lambda: len(self.api("/api/workers")) >= 3)
                yield
            finally:
                if signal.SIGINT in handlers:
                    handlers[signal.SIGINT](signal.SIGINT,None)
                thread.join(25)
                self.assertFalse(thread.is_alive(), "demo supervisor did not stop")
                self.assertFalse(self.errors, str(self.errors))

    def wait_for(self, fn):
        end = time.monotonic() + 35
        while time.monotonic() < end:
            self.assertFalse(self.errors, str(self.errors))
            try:
                value = fn()
                if value:
                    return value
            except (ConnectionError, TimeoutError):
                pass
            time.sleep(0.15)
        self.fail("Timed out waiting for demo readiness or job completion")

    def raw(self, path, role=None, data=None, headers=None, method=None):
        hdrs = dict(headers or {})
        if role:
            hdrs["Authorization"] = "Bearer " + self.keys[role]
        if data is not None:
            hdrs["Content-Type"] = "application/json"
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            connection.request(method or ("GET" if data is None else "POST"),path,
                body=json.dumps(data).encode() if data is not None else None, headers=hdrs)
            response = connection.getresponse()
            return response.status, response.headers, response.read()
        finally:
            connection.close()

    def api(self, path, role="viewer", data=None):
        status, headers, body = self.raw(path,role,data)
        self.assertTrue(200<=status<300,(path,status,body))
        self.assertIn("no-store",headers["Cache-Control"])
        return json.loads(body)

    def cookie(self, file_id):
        path = f"/api/gallery/{file_id}"
        status, hdrs, body = self.raw(path+"/play", "viewer", {})
        self.assertEqual(status,200)
        self.assertIn("no-store",hdrs["Cache-Control"])
        url = json.loads(body)["url"]
        self.assertEqual(url,path+"/file")
        cookies = SimpleCookie(hdrs["Set-Cookie"])
        ticket = cookies["lab_play"]
        self.assertTrue(ticket["httponly"])
        self.assertEqual(ticket["samesite"],"Strict")
        self.assertEqual(ticket["path"],url)
        self.assertGreater(int(ticket["max-age"]),0)
        return url, {"Cookie":"lab_play="+ticket.value}

    def test_dynamic_worker_and_gallery_playback_survive_restart(self):
        request = {"threads":2, "request_id":str(uuid.uuid4())}
        with patch.dict("os.environ", {"LAB_KINESCOPE_TOKEN":""}), self.running():
            missing = self.api("/api/jobs","operator",{"source_mode":"kinescope_project","project_id":"offline"})
            missing_path = f"/api/jobs/{missing['id']}"
            self.api(missing_path+"/start","operator",{})
            self.wait_for(lambda:self.api(missing_path)["status"]=="failed")
            self.assertEqual(self.api(missing_path)["catalog_error"],"missing_kinescope_token")
            self.assertEqual(self.raw("/api/servers","viewer",request)[0],403)
            self.assertEqual(self.raw("/api/servers","operator",request)[0],403)
            self.assertEqual(self.raw("/api/servers",None,request)[0],401)
            worker = self.api("/api/servers","admin",request)["id"]
            self.assertEqual(worker, "worker-4")
            self.assertEqual(self.api("/api/servers","admin",request)["id"],worker)
            self.assertEqual(self.raw("/api/servers","admin",{**request,"threads":3})[0],409)
            def registered():
                return next((w for w in self.api("/api/workers") if w["id"]==worker
                             and w["online"] and w["threads"]==2),None)
            self.wait_for(registered)
            self.assertEqual(len(self.api("/api/workers")),4)
            job = self.api("/api/jobs","operator",{"range":"[2,4]","chunk_size":2,"worker_ids":[worker]})
            path = f"/api/jobs/{job['id']}"
            self.api(path+"/start","operator",{})
            self.wait_for(lambda:self.api(path)["status"]=="completed")
            rows = self.api(path+"/items")
            self.assertEqual([(r["worker_id"],r["status"]) for r in rows],
                             [(worker,"completed"),(worker,"completed"),(worker,"skipped")])
            self.assertEqual(self.raw("/api/gallery")[0],401)
            listing = self.api("/api/gallery")
            self.assertEqual(listing["total"],2)
            by_title = {r["title"]: r for r in listing["items"]}
            selected = by_title["Blue frame"]
            self.assertEqual(sorted(by_title), ["Blue frame","Second recording"])
            self.assertEqual(self.api("/api/gallery?q=blue&limit=1")["items"], [selected])
            self.assertEqual((selected["available"],selected["size"],selected["worker_id"]),(True,len(WEBM),worker))
            fid = selected["id"]
            url, cookie = self.cookie(fid)
            self.assertEqual(self.raw(url)[0],401)
            other = by_title["Second recording"]["id"]
            self.assertEqual(self.raw(f"/api/gallery/{other}/file",headers=cookie)[0],401)
            status, headers, body = self.raw(url,headers={**cookie,"Range":"bytes=3-17"})
            self.assertEqual((status,body),(206,WEBM[3:18]))
            self.assertEqual(headers["Content-Range"],f"bytes 3-17/{len(WEBM)}")
            self.assertEqual(headers["Accept-Ranges"],"bytes")
            self.assertEqual(headers["Content-Type"],"video/webm")
            self.assertIn("no-store",headers["Cache-Control"])
            self.assertEqual(self.raw(url,headers={**cookie,"Range":"bytes=-8"})[2],WEBM[-8:])
            status, headers, _ = self.raw(url,headers={**cookie,"Range":f"bytes={len(WEBM)}-"})
            self.assertEqual(status,416)
            self.assertEqual(headers["Content-Range"],f"bytes */{len(WEBM)}")
            status, headers, body = self.raw(url+"?download=1",headers=cookie)
            self.assertEqual((status,body),(200,WEBM))
            self.assertIn("attachment",headers["Content-Disposition"])

            stored = Path(rows[0]["file"]["storage_path"])
            moved = stored.with_suffix(".offline")
            stored.rename(moved)
            try:
                self.assertFalse(self.api("/api/gallery?q=blue")["items"][0]["available"])
                self.assertEqual(self.raw(f"/api/gallery/{fid}/play","viewer",{})[0],404)
                self.assertEqual(self.raw(url,headers=cookie)[0],404)
            finally:
                moved.rename(stored)

        with patch.dict("os.environ", {"LAB_KINESCOPE_TOKEN":""}), self.running():
            self.assertEqual(self.api("/api/servers","admin",request)["id"],worker)
            self.wait_for(lambda:self.api("/api/servers","admin",request)["status"]=="online")
            self.assertEqual(len(self.api("/api/workers")),4)
            self.assertEqual(self.api("/api/gallery?q=blue")["items"], [selected])
            self.assertEqual(self.raw(url,headers=cookie)[0],401)
            restored_url, new_cookie = self.cookie(fid)
            self.assertEqual(self.raw(restored_url,headers=new_cookie)[2],WEBM)
            # A new session may receive different content for the same external ID.
            replacement = (Path(__file__).resolve().parents[1]/"fixtures"/"preview.webm").read_bytes()
            (self.root/"one.webm").write_bytes(replacement)
            repeated = self.api("/api/jobs","operator",{"range":"[2,2]", "worker_ids":[worker]})
            repeated_path = f"/api/jobs/{repeated['id']}"
            self.api(repeated_path+"/start","operator",{})
            self.wait_for(lambda:self.api(repeated_path)["status"]=="completed")
            copies = self.api("/api/gallery?q=Blue")["items"]
            self.assertEqual(len(copies),2)
            latest_url, latest_cookie = self.cookie(copies[0]["id"])
            self.assertEqual(self.raw(latest_url, headers=latest_cookie)[2], replacement)
            self.assertEqual(self.raw(restored_url, headers=new_cookie)[2], WEBM)
            self.assertEqual(self.api(f"/api/gallery?job_id={repeated['id']}")["items"], [copies[0]])
            self.assertEqual(self.raw(repeated_path,"operator",method="DELETE")[0],403)
            self.assertEqual(self.raw(repeated_path,method="DELETE")[0],401)
            new_file = Path(self.api(repeated_path+"/items")[0]["file"]["storage_path"])
            partial = new_file.with_suffix(".webm.part")
            partial.write_bytes(b"partial")
            self.assertTrue(new_file.with_name("metadata.json").is_file())
            self.assertEqual(self.raw(repeated_path,"admin",method="DELETE")[0],200)
            self.assertFalse(new_file.parent.exists())
            self.assertEqual(self.raw(repeated_path,"viewer")[0],404)
            self.assertEqual(self.raw(latest_url,headers=latest_cookie)[0],404)
            self.assertEqual(self.raw(restored_url,headers=new_cookie)[2], WEBM)
            self.assertEqual(self.api("/api/gallery?q=blue")["items"], [selected])
            another = self.api("/api/jobs","operator",{"range":"[2,2]", "worker_ids":[worker]})
            self.assertGreater(another["id"],repeated["id"])
            self.api(f"/api/jobs/{another['id']}/start","operator",{})
            self.wait_for(lambda:self.api(f"/api/jobs/{another['id']}")["status"]=="completed")
            self.assertGreater(self.api(f"/api/gallery?job_id={another['id']}")["items"][0]["id"],copies[0]["id"])
            settings = "/api/settings/kinescope"
            for role, expected in ((None,401),("viewer",403),("operator",403)):
                self.assertEqual(self.raw(settings,role,{"token":"test-value"})[0],expected)
                self.assertEqual(self.raw(settings,role)[0],expected)
            self.assertEqual(self.api(settings,"admin"),{"configured":False})
            self.assertEqual(self.raw(settings,"admin",{"token":"bad token"})[0],400)
            self.assertEqual(self.api(settings,"admin",{"token":"first-value"}),{"configured":True})
            self.assertEqual(self.api(settings,"admin",{"token":"second-value"}),{"configured":True})
        with patch.dict("os.environ",{"LAB_KINESCOPE_TOKEN":""}), self.running():
            self.assertEqual(self.api(settings,"admin"),{"configured":True})
            self.wait_for(lambda: all(w["workspace_kinescope"] for w in self.api("/api/workers")))
