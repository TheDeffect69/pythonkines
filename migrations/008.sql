-- Downloads keep their original root when a local worker changes storage.
ALTER TABLE files ADD COLUMN reported_root TEXT;
UPDATE files SET reported_root=(
    SELECT w.storage_path FROM downloads d JOIN workers w ON w.id=d.worker_id
    WHERE d.id=files.download_id
);
CREATE TABLE previous_job_storage (
    job_id INTEGER REFERENCES jobs(id) ON DELETE CASCADE,
    worker_id TEXT REFERENCES workers(id), storage_path TEXT NOT NULL,
    PRIMARY KEY (job_id, worker_id, storage_path)
);
