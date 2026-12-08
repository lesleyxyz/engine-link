-- Player write-back (PutEvents through hub-edge's library.Writer; docs/bridge-api.md,
-- "Write-back"): beat grids, overview waveforms, hot cues, loops and the analysed BPM/key.
-- Every position in these blobs is a sample offset of one decode of one file, so a row
-- belongs to a track *and* the audio it was served (audio_id, hub/core/performance.py):
--   sha256:<hex>  a file of the audio cache, by content hash. A stream-on-load M4A is
--                 aliased to the stored original it was cut from (same AAC samples, same
--                 edit list), so the first load and every later one share one row.
--   file:<hex>    any other file (an owned Local file): resolver, path, size and mtime.
--   fill:<id>     a stream whose stored file is not known (yet).
CREATE TABLE performance (
    track_ref            TEXT NOT NULL,
    audio_id             TEXT NOT NULL,
    beat_grid            BLOB,  -- as received (qCompress), Engine "beatData"
    overview             BLOB,  -- as received (qCompress), Engine "overviewWaveFormData"
    overview_rgb         BLOB,
    quick_cues           BLOB,  -- 8 slots + main cue, as the edge received them
    loops                BLOB,  -- 8 slots
    active_on_load_loops INTEGER NOT NULL DEFAULT 0,
    complete             INTEGER NOT NULL DEFAULT 0,  -- holds a real (not placeholder) analysis
    provisional          INTEGER NOT NULL DEFAULT 0,  -- the last write had placeholder waveforms
    sample_rate          REAL,  -- decoded from the beat grid by the edge
    sample_count         REAL,
    grid_bpm             REAL,
    cues_set             INTEGER NOT NULL DEFAULT 0,
    loops_set            INTEGER NOT NULL DEFAULT 0,
    main_cue_manual      INTEGER NOT NULL DEFAULT 0,
    bpm                  REAL CHECK (bpm IS NULL OR bpm > 0),  -- committed analysed tempo
    key_index            INTEGER CHECK (key_index IS NULL OR key_index BETWEEN 0 AND 23),
    pending_bpm          REAL,  -- written while the analysis was still provisional
    pending_key          INTEGER,
    analysed_at          REAL,  -- when bpm/key were last committed
    version              INTEGER NOT NULL DEFAULT 0,  -- +1 per write
    peer                 TEXT,
    created_at           REAL NOT NULL,
    updated_at           REAL NOT NULL,
    PRIMARY KEY (track_ref, audio_id)
) WITHOUT ROWID;

-- Every write as received, the last few per track and audio (history, protocol work).
CREATE TABLE performance_writes (
    id                   INTEGER PRIMARY KEY AUTOINCREMENT,
    track_ref            TEXT NOT NULL,
    audio_id             TEXT NOT NULL,
    version              INTEGER NOT NULL,
    kind                 TEXT NOT NULL CHECK (kind IN ('performance', 'analysis')),
    peer                 TEXT,
    received_at          REAL NOT NULL,
    beat_grid            BLOB,
    overview             BLOB,
    overview_rgb         BLOB,
    quick_cues           BLOB,
    loops                BLOB,
    active_on_load_loops INTEGER,
    bpm                  REAL,
    key_index            INTEGER,
    applied              TEXT NOT NULL  -- what the replacement rules did with it
);
CREATE INDEX performance_writes_track ON performance_writes (track_ref, audio_id, id);

-- Stream-on-load tokens mapped to the stored file their audio is, once the stream is done.
CREATE TABLE performance_aliases (
    token      TEXT PRIMARY KEY,
    track_ref  TEXT NOT NULL,
    audio_id   TEXT NOT NULL,
    created_at REAL NOT NULL
) WITHOUT ROWID;
