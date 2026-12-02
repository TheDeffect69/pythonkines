ALTER TABLE jobs ADD COLUMN retry_return_state TEXT;
ALTER TABLE jobs ADD COLUMN retry_started_at REAL;
ALTER TABLE range_chunks ADD COLUMN status_before_retry TEXT;

CREATE TABLE retry_items(
 chunk_id INTEGER NOT NULL REFERENCES range_chunks(id),
 external_id INTEGER NOT NULL,
 PRIMARY KEY(chunk_id,external_id)
);

DROP TRIGGER item_state_lease;
CREATE TRIGGER item_state_lease AFTER UPDATE OF status ON range_chunks
WHEN NEW.status='leased' AND OLD.status!='leased'
BEGIN
 INSERT INTO item_state_history(job_id,external_id,chunk_id,attempt,worker_id,seq,ts,status)
 WITH RECURSIVE ids(eid) AS (
 SELECT NEW.next_id WHERE NEW.status_before_retry IS NULL AND NEW.next_id<=NEW.range_end
 UNION ALL SELECT eid+1 FROM ids WHERE eid<NEW.range_end
 ), pending(eid) AS (
 SELECT eid FROM ids WHERE NOT EXISTS(SELECT 1 FROM items WHERE job_id=NEW.job_id AND external_id=eid)
 UNION ALL SELECT external_id FROM retry_items WHERE chunk_id=NEW.id
 )
 SELECT NEW.job_id,eid,NEW.id,NEW.attempt,NEW.leased_by,0,NEW.leased_at,'pending' FROM pending;
END;

DROP TRIGGER item_state_revoke;
CREATE TRIGGER item_state_revoke AFTER UPDATE OF status ON range_chunks
WHEN OLD.status='leased' AND NEW.status IN ('queued','cancelled')
BEGIN
 INSERT INTO item_state_history(job_id,external_id,chunk_id,attempt,worker_id,seq,ts,status)
 SELECT h.job_id,h.external_id,h.chunk_id,h.attempt,h.worker_id,2147483647,
 (julianday('now')-2440587.5)*86400.0,'cancelled'
 FROM item_states s JOIN item_state_history h ON h.id=s.history_id
 WHERE s.job_id=OLD.job_id AND s.external_id BETWEEN OLD.range_start AND OLD.range_end
 AND h.chunk_id=OLD.id AND h.attempt=OLD.attempt AND h.seq<2147483647;
END;

-- Each granted download has its own audit entry in the durable transition ledger.
CREATE VIEW download_attempts AS
 SELECT job_id,external_id,chunk_id,attempt AS lease_attempt,worker_id,
        seq AS start_seq,ts AS started_at,next_ts AS ended_at,
        coalesce(next_status,'downloading') AS status
 FROM (
  SELECT *, lead(ts) OVER trail AS next_ts, lead(status) OVER trail AS next_status
  FROM item_state_history
  WINDOW trail AS (PARTITION BY chunk_id,attempt,external_id ORDER BY seq)
 ) WHERE status='downloading';
