ALTER TABLE workers ADD COLUMN public_scan INTEGER NOT NULL DEFAULT 0;
ALTER TABLE files ADD COLUMN central INTEGER NOT NULL DEFAULT 0;
ALTER TABLE managed_servers ADD COLUMN retired_at REAL;

CREATE TABLE scan_downloads (
    scan_job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    external_id INTEGER NOT NULL,
    download_job_id INTEGER NOT NULL UNIQUE REFERENCES jobs(id) ON DELETE CASCADE,
    PRIMARY KEY (scan_job_id, external_id)
);

CREATE INDEX scan_findings ON items(job_id, ts DESC, id DESC) WHERE status='found';
