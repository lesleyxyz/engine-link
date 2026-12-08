-- Phase 2 download layer: track refs linked to cached audio files, LRU bookkeeping, and
-- background acquisition jobs that survive restarts.

-- Several track refs can point at one cached file: a Spotify track matched to a YouTube
-- video, or the same recording reached from two providers.
CREATE TABLE audio_links (
    track_ref  TEXT PRIMARY KEY,
    sha256     TEXT NOT NULL REFERENCES audio_manifest (sha256) ON DELETE CASCADE,
    via        TEXT NOT NULL,  -- resolver id that produced or matched it
    confidence REAL NOT NULL DEFAULT 1.0,  -- 1.0: the track's own audio; lower: a match
    linked_at  REAL NOT NULL
) WITHOUT ROWID;
CREATE INDEX audio_links_sha256 ON audio_links (sha256);

ALTER TABLE audio_manifest ADD COLUMN last_used_at REAL;

-- One row per track the prepare loop has worked on (fed by Wanted).
CREATE TABLE acquisition_jobs (
    track_ref       TEXT PRIMARY KEY,
    status          TEXT NOT NULL
                    CHECK (status IN ('queued', 'running', 'done', 'failed', 'gave_up')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL,
    last_resolver   TEXT,
    last_error      TEXT,
    updated_at      REAL NOT NULL
) WITHOUT ROWID;
CREATE INDEX acquisition_jobs_due ON acquisition_jobs (status, next_attempt_at);
