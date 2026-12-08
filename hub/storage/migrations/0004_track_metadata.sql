-- BPM and key a confident match found for a track, shown on its rows instead of the
-- provider's own estimate: Beatport's values for a Spotify track matched by ISRC (the
-- beatportdl resolver), which beat ReccoBeats' and Spotify's. NULL: the match had none.
CREATE TABLE track_metadata (
    track_ref   TEXT PRIMARY KEY,
    bpm         REAL,
    key_camelot TEXT,
    key_text    TEXT,
    source      TEXT NOT NULL,  -- the matched track's provider, e.g. "beatport"
    updated_at  REAL NOT NULL
) WITHOUT ROWID;
