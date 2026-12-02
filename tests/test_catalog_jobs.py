import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import gallery
from agent import SourceError
from coordinator import Coordinator, Problem, select_items


class CatalogJobs(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"
        self.svc = Coordinator(self.path)
        self.addCleanup(lambda: self.svc.close())
        with self.svc.transaction() as db:
            for name in ("live", "fixture"):
                self.svc.register(db, {"id": name, "storage_path": tmp.name,
                                       "workspace_kinescope": name == "live"}, name)
        self.records = [
            dict(video_id="uuid-a", project_id="project", play_link="https://kinescope.io/21", title="A"),
            dict(video_id="uuid-b", project_id="project", play_link="https://kinescope.io/abc", title="B")]
        self.token = patch.dict(os.environ, LAB_KINESCOPE_TOKEN="test-catalog-token")
        self.token.start()
        self.addCleanup(self.token.stop)

    def start(self, mode, **fields):
        with self.svc.transaction() as db:
            job = self.svc.create_job(db, dict(source_mode=mode, project_id="project", **fields), "operator")
            self.assertEqual(self.svc.control(db, job["id"], "start", {}, "operator")["status"], "validating")
            return job["id"]

    def restart(self):
        self.svc.close()
        self.svc = Coordinator(self.path)

    def test_restart_uses_committed_catalog_but_new_job_lists_again(self):
        first = self.start("kinescope_project")
        self.restart()  # restart during validation
        with patch("kinescope_index.fetch_catalog", side_effect=[self.records, self.records[1:]]) as fetch:
            self.svc.prepare_catalog()
            self.restart()  # restart after validation
            self.svc.prepare_catalog()
            with self.svc.transaction() as db:
                self.assertIsNone(self.svc.lease(db, "fixture")["chunk"])
                chunk = self.svc.lease(db, "live")["chunk"]
                self.assertEqual(chunk["range_end"], 1)
                self.assertEqual(chunk["source_records"]["1"]["video_id"], "uuid-b")
                envelope = dict(chunk_id=chunk["id"], attempt=chunk["attempt"])
                for slot in (0,1):
                    self.svc.worker_op(db, "live", "progress", dict(envelope, external_id=slot, status="skipped"))
                self.svc.worker_op(db, "live", "complete", envelope)
            second = self.start("kinescope_project")
            self.svc.prepare_catalog()
            self.assertEqual(fetch.call_count, 2)
        with self.svc.transaction() as db:
            self.assertEqual([r["source_video_id"] for r in select_items(db, first, {})], ["uuid-a", "uuid-b"])
            self.assertEqual(self.svc.job_summary(db, second)["processed"], 0)
            self.assertEqual(self.svc.lease(db, "live")["chunk"]["source_records"]["0"]["video_id"], "uuid-b")

    def test_numeric_range_keeps_holes_and_empty_project_finishes(self):
        jid = self.start("kinescope_range", range="[20,22]")
        with patch("kinescope_index.fetch_catalog", return_value=self.records):
            self.svc.prepare_catalog()
        with self.svc.transaction() as db:
            chunk = self.svc.lease(db, "live")["chunk"]
            self.assertEqual((chunk["range_start"], chunk["range_end"]), (20,22))
            self.assertEqual(list(chunk["source_records"]), ["21"])
            self.svc.control(db, jid, "stop", {}, "operator")
        empty = self.start("kinescope_project")
        with patch("kinescope_index.fetch_catalog", return_value=[]):
            self.svc.prepare_catalog()
        with self.svc.transaction(False) as db:
            job = self.svc.job_summary(db, empty)
            self.assertEqual((job["status"],job["total_items"],job["progress_percent"]), ("completed",0,100))

    def test_failed_and_cancelled_import_do_not_publish_partial_catalog(self):
        denied = self.start("kinescope_project")
        with patch("kinescope_index.fetch_catalog", side_effect=SourceError("forbidden", "http_403")):
            self.svc.prepare_catalog()
        cancelled = self.start("kinescope_project")
        def stop_during_list(*args):
            with self.svc.transaction() as db:
                self.svc.control(db,cancelled,"stop",{},"operator")
            return self.records
        with patch("kinescope_index.fetch_catalog", side_effect=stop_during_list):
            self.svc.prepare_catalog()
        with self.svc.transaction(False) as db:
            self.assertEqual(self.svc.job_summary(db,denied)["catalog_error"], "http_403")
            self.assertEqual(self.svc.job_summary(db,cancelled)["status"], "stopped")
            self.assertEqual(db.execute("SELECT count(*) FROM job_videos").fetchone()[0], 0)

    def test_source_configuration_is_validated(self):
        with self.svc.transaction() as db:
            for config in ({"source_mode":"kinescope_project"}, {"project_id":"unused"},
                           {"source_mode":"kinescope_project","project_id":"test-catalog-token"},
                           {"source_mode":"kinescope_range","project_id":"project","range":"[8,]"}):
                with self.subTest(config=config), self.assertRaises(Problem):
                    self.svc.create_job(db, config, "operator")

    def test_small_catalog_is_shared_by_the_four_ready_workers(self):
        workers = ["live", "second", "third", "fourth"]
        with self.svc.transaction() as db:
            for name in workers[1:] + ["no-space"]:
                self.svc.register(db, {"id":name,"storage_path":str(self.path.parent),
                                      "workspace_kinescope":True}, name)
            self.svc.heartbeat(db,"no-space",{"metrics":{"storage_writable":False}})
        self.start("kinescope_project",chunk_size=100)
        catalog = [dict(self.records[0], video_id=str(i)) for i in range(19)]
        with patch("kinescope_index.fetch_catalog",return_value=catalog):
            self.svc.prepare_catalog()
        with self.svc.transaction() as db:
            for name in ("fixture","no-space"):
                self.assertIsNone(self.svc.lease(db,name)["chunk"])
            blocks = [self.svc.lease(db,name)["chunk"] for name in workers]
            self.assertEqual([(b["range_start"],b["range_end"]) for b in blocks],
                             [(0,4),(5,9),(10,14),(15,18)])

    def test_gallery_filters_project_across_jobs_before_pagination(self):
        ids = []
        for project in ("course", "other", "course"):
            with self.svc.transaction() as db:
                job = self.svc.create_job(db, dict(source_mode="kinescope_project",
                                                   project_id=project, name=project), "operator")
                jid = job["id"]
                ids.append(jid)
                self.svc.control(db, jid, "start", {}, "operator")
            with patch("kinescope_index.fetch_catalog", return_value=self.records[:1]):
                self.svc.prepare_catalog()
            with self.svc.transaction() as db:
                chunk = self.svc.lease(db, "live")["chunk"]
                envelope = dict(chunk_id=chunk["id"], attempt=chunk["attempt"])
                self.svc.worker_op(db, "live", "progress", dict(envelope, external_id=0,
                    status="completed", file={"storage_path":str(self.path.parent/"video.webm"), "size":1}))
                self.svc.worker_op(db, "live", "complete", envelope)
        with self.svc.transaction(False) as db:
            page = gallery.listing(db, "a", 1, 1, project_id="course")
            self.assertEqual(page["total"], 2)
            self.assertEqual([item["job_id"] for item in page["items"]], [ids[0]])
            self.assertEqual({job["id"] for job in page["jobs"]}, set(ids))
            self.assertEqual(gallery.listing(db, "", 0, 10, project_id="other")["total"], 1)
