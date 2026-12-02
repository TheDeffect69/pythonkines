-- Keep deleted job URLs, lease IDs and playback cookies from addressing new objects.
CREATE TABLE retired_ids (entity TEXT PRIMARY KEY, last_id INTEGER NOT NULL);
INSERT INTO retired_ids VALUES ('jobs',0),('range_chunks',0),('files',0);

-- A revoked lease can still be draining a file on the worker. Its next poll
-- for work acknowledges that its processing threads have returned.
CREATE TABLE draining_workers (
    worker_id TEXT REFERENCES workers(id), job_id INTEGER REFERENCES jobs(id) ON DELETE CASCADE,
    PRIMARY KEY (worker_id, job_id)
);
CREATE TRIGGER remember_revoked_worker AFTER UPDATE ON range_chunks
WHEN OLD.status='leased' AND OLD.leased_by IS NOT NULL AND NEW.status IN ('queued','cancelled')
BEGIN
    INSERT OR IGNORE INTO draining_workers VALUES (OLD.leased_by, OLD.job_id);
END;
