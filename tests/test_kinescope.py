import hashlib
import io
import json
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import Mock, patch

from agent import Fixture, Kinescope, SourceError, Worker
from kinescope_index import build_index, fetch_catalog, workspace_projects


class Response(io.BytesIO):
    status = 200
    headers = {}


class KinescopeContractTests(unittest.TestCase):
    @patch("kinescope_index.ProjectList.api_json")
    def test_workspace_project_selector_reads_all_pages_and_only_exposes_name_and_id(self, api):
        api.side_effect = [
            {"meta":{"pagination":{"page":p,"per_page":1,"total":2}},
             "data":[{"id":f"id-{p}","name":f"Course {p}","description":"private"}]} for p in (1,2)]
        self.assertEqual(workspace_projects("example"), [
            {"id":"id-1","name":"Course 1"},{"id":"id-2","name":"Course 2"}])
        self.assertIn("page=2", api.call_args.args[0])

    def setUp(self):
        self.payload = b"authorized workspace video"
        self.asset = {"quality":"original","filetype":"mp4","file_size":len(self.payload),
                      "md5":hashlib.md5(self.payload, usedforsecurity=False).hexdigest(),
                      "download_link":"https://s3.kinescope.io/assets/video.mp4?sign=private-test-value"}
        self.video = {"id":"video-uuid","title":"Test","play_link":"https://kinescope.io/27",
                      "status":"done","assets":[self.asset]}
        self.source = Kinescope({"27":"video-uuid"}, "private-test-token")
        self.requests = []
        self.source.http = Mock()
        self.source.http.open.side_effect = self.open
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.worker = Worker(None, self.source, "worker", 1, Path(root.name), 1)

    def open(self, request, timeout):
        self.requests.append((request.full_url, request.get_header("Authorization")))
        if request.full_url.startswith(Kinescope.api):
            return Response(json.dumps({"data":self.video}).encode())
        if request.full_url == self.video["play_link"]:
            return Response(b"player")
        if request.full_url == self.asset["download_link"]:
            return Response(self.payload)
        self.fail("Unexpected HTTP request")

    def process(self, n=27):
        return self.worker.process_item(n, {"max_retries":0}, lambda _:None, lambda:None,
                                        lambda _:None, lambda *args:None)

    def test_real_source_contract_and_no_secret_in_results(self):
        result = self.process()
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["file"]["sha256"], hashlib.sha256(self.payload).hexdigest())
        self.assertEqual(Path(result["file"]["storage_path"]).read_bytes(), self.payload)
        self.assertEqual(self.requests, [(Kinescope.api+"/video-uuid","Bearer private-test-token"),
                         (self.video["play_link"],None),(self.asset["download_link"],None)])
        self.assertNotIn("private-test", json.dumps(result))
        self.assertNotIn("private-test", Path(result["file"]["storage_path"]).with_name("metadata.json").read_text())

    def test_missing_remote_checksum_verifies_full_transfer(self):
        del self.asset["md5"]
        self.assertEqual(self.process()["file"]["sha256"], hashlib.sha256(self.payload).hexdigest())

    def test_cdn_packaging_size_and_framing(self):
        self.asset["file_size"] = 2
        for chunked in (False, True):
            with self.subTest(chunked=chunked):
                response = Response(self.payload)
                response.headers = {"Content-Type":"video/mp4"}
                response.chunked = chunked
                if not chunked:
                    response.headers["Content-Length"] = str(len(self.payload))
                self.source.http.open.side_effect = lambda req,timeout: (
                    response if req.full_url == self.asset["download_link"] else self.open(req,timeout))
                result = self.process()
                self.assertEqual(result["status"], "completed")
                self.assertEqual(result["metadata"]["size"], len(self.payload))
                self.assertEqual(result["file"]["size"], len(self.payload))
                self.assertEqual(result["file"]["sha256"], hashlib.sha256(self.payload).hexdigest())
                with patch.object(self.source, "open", wraps=self.source.open) as opened:
                    self.assertEqual(self.process()["file"], result["file"])
                    self.assertFalse(any(args[0] == self.asset["download_link"] for args,_ in opened.call_args_list))
                Path(result["file"]["storage_path"]).unlink()

    def test_html_response_is_not_published_as_video(self):
        response = Response(b"<html>login</html>")
        response.headers = {"Content-Type":"text/html"}
        self.source.http.open.side_effect = lambda req,timeout: (
            response if req.full_url == self.asset["download_link"] else self.open(req,timeout))
        self.assertEqual(self.process()["error"], "unexpected_download_type")

    def test_missing_permission_and_unlisted_id(self):
        self.assertEqual(self.process(54)["status"], "skipped")
        self.assertFalse(self.requests)
        self.asset["url"] = self.asset.pop("download_link")
        self.assertEqual(self.process()["status"], "skipped")
        self.assertEqual(len(self.requests), 2)

    def test_public_numeric_check_skips_download_and_sends_no_token(self):
        self.source.check_public_pages = True
        self.source.index.clear()
        result = self.process()
        self.assertEqual(result["status"], "skipped")
        self.assertEqual(result["metadata"]["source_url"], "https://kinescope.io/27")
        self.assertEqual(self.requests, [("https://kinescope.io/27", None)])

    def test_download_rejects_foreign_origin_and_corrupt_bytes(self):
        self.asset["download_link"] = "https://kinescope.io.other.example/x"
        self.assertEqual(self.process()["error"], "invalid_download_origin")
        self.assertEqual(len(self.requests), 2)
        self.asset["download_link"] = "https://s3.kinescope.io/x"
        self.asset["md5"] = "0" * 32
        self.assertEqual(self.process()["error"], "checksum_mismatch")

    def test_denied_page_prevents_download(self):
        def denied(req, timeout):
            if req.full_url == self.video["play_link"]:
                raise urllib.error.HTTPError(req.full_url,403,"denied",{},io.BytesIO(b""))
            return self.open(req, timeout)
        self.source.http.open.side_effect = denied
        self.assertEqual(self.process()["status"], "forbidden")
        self.assertEqual(self.source.http.open.call_count, 2)

    def test_workspace_pagination_uses_numeric_player_links(self):
        source = Mock()
        source.api_json.side_effect = [
            {"meta":{"pagination":{"page":1,"per_page":1,"total":2}},
             "data":[dict(self.video, project_id="project")]},
            {"meta":{"pagination":{"page":2,"per_page":1,"total":2}},
             "data":[dict(self.video, project_id="project", play_link="https://kinescope.io/xyz")]}]
        self.assertEqual(build_index(source, "project"), ({"27":"video-uuid"}, 1))

    def catalog_chunk(self, video_id, mode, job_id, slot):
        return {"job_id":job_id, "source_mode":mode, "max_retries":0, "project_id":"project",
                "source_records":{str(slot):{"project_id":"project","video_id":video_id}}}

    def leased(self, chunk, slot):
        return self.worker.process_item(slot,chunk,lambda _:None,lambda:None,lambda _:None,lambda *args:None)

    def test_project_and_range_select_workspace_source_and_isolate_identical_slots(self):
        video_id="5acf0d0e-c13c-4126-97ad-ac9a52f8efa7"
        self.video.update(id=video_id,project_id="project",play_link="https://kinescope.io/ShortID")
        self.worker.source=Fixture("http://localhost")
        previous=None
        for job_id, mode in enumerate(("kinescope_project","kinescope_range"),start=1):
            with self.subTest(mode=mode):
                if mode=="kinescope_range":
                    self.video["play_link"]="https://kinescope.io/27"
                result=self.leased(self.catalog_chunk(video_id,mode,job_id,27),27)
                self.assertEqual(result["status"],"completed")
                self.assertEqual(result["metadata"]["video_id"],video_id)
                self.assertEqual(result["metadata"]["project_id"],"project")
                path=Path(result["file"]["storage_path"])
                self.assertTrue(path.is_relative_to(self.worker.root/"jobs"/str(job_id)))
                self.assertNotEqual(path,previous)
                self.assertEqual(path.read_bytes(),self.payload)
                self.assertNotIn("private-test",path.with_name("metadata.json").read_text())
                previous=path
        self.assertEqual([req for req, _ in self.requests], [Kinescope.api+"/"+video_id,self.asset["download_link"]]*2)
        self.assertTrue(all(token is None for req,token in self.requests if req==self.asset["download_link"]))

    def test_catalog_hole_moved_video_and_revoked_permission(self):
        chunk=self.catalog_chunk(self.video["id"],"kinescope_range",1,27)
        self.source.check_public_pages=True
        self.assertEqual(self.leased(chunk,28)["error"],"outside_workspace_catalog")
        self.assertEqual(self.requests,[])
        self.video["project_id"]="other"
        self.assertEqual(self.leased(chunk,27)["error"],"video_outside_project")
        self.video["project_id"]="project"
        self.asset["url"]=self.asset.pop("download_link")
        self.assertEqual(self.leased(chunk,27)["status"],"skipped")
        self.assertEqual([url for url,_ in self.requests],[Kinescope.api+"/"+self.video["id"]]*2)


class CatalogDiscoveryTests(unittest.TestCase):
    def page(self, number, total, vid, link):
        return {"meta":{"pagination":{"page":number,"per_page":1,"total":total}},
                "data":[{"id":vid,"project_id":"pr-1","play_link":link,"title":"Test",
                         "assets":[{"download_link":"not-for-publication"}]}]}

    def test_fresh_full_catalog_with_uuid_and_short_or_numeric_player_links(self):
        source=Mock()
        uuid="c257febf-fd70-4749-99b3-8c30c4b4533b"
        first=self.page(1,2,uuid,"https://kinescope.io/uuidPlayer")
        second=self.page(2,2,"shortVideoId","https://kinescope.io/27")
        source.api_json.side_effect=[first,second,self.page(1,1,"added","https://kinescope.io/123")]
        catalog=fetch_catalog(source,"pr-1")
        self.assertEqual([entry["video_id"] for entry in catalog],[uuid,"shortVideoId"])
        self.assertEqual(set(catalog[0]),{"video_id","project_id","title","play_link"})
        self.assertEqual(fetch_catalog(source,"pr-1")[0]["video_id"],"added")
        self.assertEqual([urllib.parse.parse_qs(call.args[0][1:])["page"][0]
                          for call in source.api_json.call_args_list],["1","2","1"])

    def test_access_denial_and_incomplete_pagination_fail_entire_refresh(self):
        first=self.page(1,2,"first","https://kinescope.io/10")
        for error in ("http_401","http_403"):
            source=Mock()
            source.api_json.side_effect=[first,SourceError("forbidden",error)]
            with self.subTest(error=error),self.assertRaisesRegex(SourceError,error):
                fetch_catalog(source,"pr-1")
            self.assertEqual(source.api_json.call_count,2)
        empty={"data":[],"meta":{"pagination":{"page":2,"per_page":1,"total":2}}}
        repeated=self.page(2,2,"first","https://kinescope.io/10")
        changed=self.page(2,3,"last","https://kinescope.io/11")
        outside=self.page(2,2,"last","https://kinescope.io/11")
        outside["data"][0]["project_id"]="foreign"
        for page in [empty,repeated,changed,outside]:
            source=Mock()
            source.api_json.side_effect=[first,page]
            with self.subTest(page=page),self.assertRaises(ValueError):
                fetch_catalog(source,"pr-1")

    @patch("kinescope_index.time.sleep")
    def test_rate_limits_retry_same_page_and_respect_wait_budget(self, sleep):
        source=Mock()
        limited=SourceError("rate_limited","http_429",2)
        source.api_json.side_effect=[limited,self.page(1,1,"first","https://kinescope.io/10")]
        self.assertEqual(len(fetch_catalog(source,"pr-1")),1)
        self.assertEqual(source.api_json.call_args_list[0],source.api_json.call_args_list[1])
        self.assertGreaterEqual(sleep.call_args.args[0],2)
        for wait, calls in [(2,3),(100,1)]:
            source=Mock()
            source.api_json.side_effect=SourceError("rate_limited","http_429",wait)
            with self.subTest(wait=wait), self.assertRaisesRegex(SourceError,"http_429"):
                fetch_catalog(source,"pr-1")
            self.assertEqual(source.api_json.call_count,calls)
