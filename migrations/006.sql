ALTER TABLE jobs ADD COLUMN source_mode TEXT NOT NULL DEFAULT 'range';
ALTER TABLE jobs ADD COLUMN project_id TEXT;
ALTER TABLE jobs ADD COLUMN catalog_error TEXT;
ALTER TABLE jobs ADD COLUMN job_storage INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workers ADD COLUMN workspace_kinescope INTEGER NOT NULL DEFAULT 0;
CREATE TABLE job_videos (
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    slot INTEGER NOT NULL,
    video_id TEXT NOT NULL,
    play_link TEXT NOT NULL,
    title TEXT NOT NULL,
    PRIMARY KEY (job_id, slot),
    UNIQUE (job_id, video_id)
);
