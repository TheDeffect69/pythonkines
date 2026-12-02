import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import gallery
import job_deletion
import server_fleet
from coordinator import Coordinator
from storage import MIGRATIONS


class GalleryStorageTests(unittest.TestCase):
    def test_existing_job_can_be_read_and_deleted_after_switching_storage(self):
        with tempfile.TemporaryDirectory() as temp:
            project = Path(temp).resolve()
            state = project/".lab"
            dbpath = state/"lab.sqlite"
            server_fleet.setup_fleet(dbpath)
            svc = Coordinator(dbpath)
            self.addCleanup(svc.close)
            wid = "worker-1"
            with patch.object(server_fleet, "DEFAULT_STATE", state), patch.dict(os.environ,
                    LAB_FLEET_STATE=str(state), LAB_FLEET_SHARED_STORAGE="0"):
                old = state/wid
                new = server_fleet.storage_root(state,wid,False)
                self.assertEqual(new, project/"downloads"/wid)
                self.assertEqual(server_fleet.storage_root(state/"live",wid,True),
                                 project/"downloads"/"sessions"/"live"/"media")
                with svc.transaction() as db:
                    paths = []
                    jobs = []
                    for root in (old,new):
                        svc.register(db, {"id":wid,"storage_path":str(root)}, wid)
                        jid = svc.create_job(db, {"range":"[0,0]"}, "operator")["id"]
                        jobs.append(jid)
                        svc.control(db, jid, "start", {}, "operator")
                        chunk = svc.lease(db, wid)["chunk"]
                        env = dict(chunk_id=chunk["id"], attempt=chunk["attempt"])
                        file = root/"jobs"/str(jid)/"0"/"0"/"video.webm"
                        paths.append(file)
                        file.parent.mkdir(parents=True)
                        file.write_bytes(b"abc")
                        svc.worker_op(db, wid, "progress", dict(env, external_id=0,
                            status="completed", file={"storage_path":str(file),"size":3}))
                        svc.worker_op(db, wid, "complete", env)
                    self.assertEqual([r["available"] for r in gallery.listing(db,"",0,10)["items"]],[True,True])
                    job_deletion.remove(db,svc.job_summary(db,jobs[0]))
                    self.assertFalse(paths[0].exists())
                    self.assertEqual(paths[1].read_bytes(),b"abc")
            svc.close()

    def test_old_completed_download_after_upgrade_and_on_a_remote_mount(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            path = root / "old.sqlite"
            db = sqlite3.connect(path)
            try:
                db.execute("CREATE TABLE schema_migrations(version TEXT PRIMARY KEY)")
                for sql in sorted(MIGRATIONS.glob("*.sql")):
                    if sql.name >= "006.sql":
                        break
                    db.executescript(sql.read_text(encoding="utf-8"))
                    db.execute("INSERT INTO schema_migrations VALUES(?)", (sql.name,))
                db.execute("""INSERT INTO jobs(name,status,range_start,range_end,next_start,chunk_size,threads,
                              rate_limit,max_retries,request_timeout_seconds,min_free_space_gb,created_at,updated_at)
                              VALUES('old','completed',0,0,1,1,1,20,1,30,0,1,2)""")
                db.execute("""INSERT INTO workers(id,name,version,storage_path,threads,last_heartbeat,registered_at)
                              VALUES('remote','Remote','1','/srv/video',1,1,1)""")
                db.execute("""INSERT INTO range_chunks(job_id,range_start,range_end,next_id,status,created_at,updated_at)
                              VALUES(1,0,0,1,'done',1,2)""")
                db.execute("INSERT INTO items VALUES(1,1,0,1,'remote','completed',NULL,2)")
                db.execute("INSERT INTO downloads VALUES(1,1,'remote',1,'completed',2)")
                db.execute("INSERT INTO files VALUES(1,1,'/srv/video/0/video.webm','{}',3)")
                db.execute("INSERT INTO media_metadata VALUES(1,?)", (json.dumps({"title":"Урок"}),))
                db.commit()
            finally:
                db.close()
            media = root / "mount" / "0" / "video.webm"
            media.parent.mkdir(parents=True)
            media.write_bytes(b"abc")
            svc = Coordinator(path)
            try:
                with svc.transaction(False) as db, patch.dict(os.environ, LAB_GALLERY_ROOTS="{}"):
                    self.assertEqual(svc.job_summary(db,1)["source_mode"], "range")
                    self.assertFalse(gallery.listing(db,"",0,10)["items"][0]["available"])
                    with patch.dict(os.environ, LAB_GALLERY_ROOTS=json.dumps({"remote":str(root/"mount")})):
                        item, = gallery.listing(db,"урок",0,10)["items"]
                        self.assertTrue(item["available"])
                        self.assertEqual(gallery.lookup(db,item["id"]), (media.resolve(),3))
                        media.unlink()
                        self.assertFalse(gallery.listing(db,"УРОК",0,10)["items"][0]["available"])
            finally:
                svc.close()

    def test_gallery_ignores_staging_paths_and_untrusted_roots(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, LAB_GALLERY_ROOTS=json.dumps({"w":tmp})):
            base = Path(tmp)
            for relative in ("video.mp4.part",".partial/video.mp4","sub/../video.mp4"):
                (base/relative).parent.mkdir(parents=True, exist_ok=True)
                (base/relative).write_bytes(b"x")
                record = dict(worker_id="w", reported_root="/srv/worker", size=1,
                              storage_path="/srv/worker/"+relative)
                with self.subTest(relative=relative):
                    self.assertIsNone(gallery.local_file(record))

    def test_legacy_shared_file_survives_until_last_job_is_deleted(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            media = root/"0"/"0"/"video.webm"
            media.parent.mkdir(parents=True)
            media.write_bytes(b"abc")
            sidecar = media.with_name("metadata.json")
            sidecar.write_text("{}")
            svc = Coordinator(root/"state.sqlite")
            try:
                ids = []
                with svc.transaction() as db:
                    svc.register(db, {"id":"w", "storage_path":str(root)}, "w")
                    for _ in range(2):
                        jid = svc.create_job(db, {"range":"[0,0]"}, "operator")["id"]
                        ids.append(jid)
                        db.execute("UPDATE jobs SET job_storage=0 WHERE id=?", (jid,))
                        svc.control(db, jid, "start", {}, "operator")
                        chunk = svc.lease(db, "w")["chunk"]
                        envelope = dict(chunk_id=chunk["id"], attempt=chunk["attempt"])
                        svc.worker_op(db, "w", "progress", dict(envelope, external_id=0,
                            status="completed", file={"storage_path":str(media),"size":3}))
                        svc.worker_op(db, "w", "complete", envelope)
                with patch.dict(os.environ, LAB_GALLERY_ROOTS="{}"), self.assertRaises(gallery.GalleryError):
                    with svc.transaction() as db:
                        job_deletion.remove(db, svc.job_summary(db, ids[0]))
                with patch.dict(os.environ, LAB_GALLERY_ROOTS=json.dumps({"w":tmp})):
                    for jid in ids:
                        with svc.transaction() as db:
                            job_deletion.remove(db, svc.job_summary(db, jid))
                            self.assertEqual(list(db.execute("PRAGMA foreign_key_check")), [])
                        self.assertEqual(media.exists(), jid == ids[0])
                        self.assertEqual(sidecar.exists(), jid == ids[0])
            finally:
                svc.close()
