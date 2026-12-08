-- Initial schema. Timestamps are epoch seconds (REAL). JSON columns hold pydantic dumps.

-- Small key-value store: the discovery token, provider markers, ...
CREATE TABLE kv (
    namespace  TEXT NOT NULL,
    key        TEXT NOT NULL,
    value      TEXT NOT NULL,  -- JSON
    updated_at REAL NOT NULL,
    PRIMARY KEY (namespace, key)
) WITHOUT ROWID;

-- Stable wire ids (core/ids.py). AUTOINCREMENT guarantees an id is never reused, even
-- after a row is deleted. One sequence for tracks and nodes, so the two never collide.
CREATE TABLE wire_ids (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    kind       TEXT NOT NULL CHECK (kind IN ('track', 'node')),
    ref        TEXT NOT NULL,  -- "provider:key" for tracks, "provider/key" for nodes
    created_at REAL NOT NULL,
    UNIQUE (kind, ref)
);

-- Last known metadata of every track the hub has listed (core/catalog.py). GetTrack and
-- Wanted answer from here without calling a provider.
CREATE TABLE catalog (
    ref          TEXT PRIMARY KEY,
    provider     TEXT NOT NULL,
    data         TEXT NOT NULL,  -- Track JSON
    last_context TEXT,           -- node ref or "search:<normalized query>" last listed in
    updated_at   REAL NOT NULL
) WITHOUT ROWID;

-- Provider call cache and providers' namespaced caches (core/cache.py).
CREATE TABLE cache (
    namespace   TEXT NOT NULL,
    key         TEXT NOT NULL,
    value       TEXT NOT NULL,  -- JSON
    args        TEXT,           -- JSON of the call arguments, for debugging
    created_at  REAL NOT NULL,
    fresh_until REAL NOT NULL,
    stale_until REAL NOT NULL,
    PRIMARY KEY (namespace, key)
) WITHOUT ROWID;
CREATE INDEX cache_stale_until ON cache (stale_until);

-- Artwork thumbnails (core/artwork.py). NULL data records a miss (negative cache).
CREATE TABLE artwork (
    key        TEXT PRIMARY KEY,  -- "<provider>:<artwork key>"
    data       BLOB,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL
) WITHOUT ROWID;
CREATE INDEX artwork_expires_at ON artwork (expires_at);

-- Search History (core/history.py): one row per normalized query, newest = max updated_at.
CREATE TABLE search_history (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    query_norm      TEXT NOT NULL UNIQUE,
    query_text      TEXT NOT NULL,
    track_refs      TEXT NOT NULL DEFAULT '[]',  -- JSON list in merged order
    provider_states TEXT NOT NULL DEFAULT '{}',  -- JSON {provider: "ok"|"timeout"|...}
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL
);
CREATE INDEX search_history_updated_at ON search_history (updated_at);

-- Wanted (core/wanted.py): tracks the user tried to load that have no audio yet.
CREATE TABLE wanted (
    ref               TEXT PRIMARY KEY,
    added_at          REAL NOT NULL,
    last_requested_at REAL NOT NULL,
    request_count     INTEGER NOT NULL DEFAULT 1,
    context           TEXT,  -- the query or playlist the track was loaded from
    status            TEXT NOT NULL DEFAULT 'wanted'
                      CHECK (status IN ('wanted', 'preparing', 'resolved', 'failed')),
    note              TEXT
) WITHOUT ROWID;
CREATE INDEX wanted_last_requested_at ON wanted (last_requested_at);

-- Blob tokens handed to Engine in TrackBlobUrl.url. /download looks the token up here and
-- never builds a filesystem path from the request.
CREATE TABLE blobs (
    token        TEXT PRIMARY KEY,
    track_ref    TEXT NOT NULL,
    resolver     TEXT NOT NULL,
    locator      TEXT NOT NULL,  -- JSON, passed to Resolver.reopen()
    size         INTEGER NOT NULL CHECK (size > 0),
    ext          TEXT NOT NULL,
    mime         TEXT NOT NULL,
    created_at   REAL NOT NULL,
    last_used_at REAL NOT NULL
) WITHOUT ROWID;
CREATE INDEX blobs_track ON blobs (track_ref, resolver);

-- Phase 2 audio cache: content-addressed files under data/audio/.
CREATE TABLE audio_manifest (
    sha256      TEXT PRIMARY KEY,
    track_ref   TEXT NOT NULL,
    file        TEXT NOT NULL,
    size        INTEGER NOT NULL,
    ext         TEXT NOT NULL,
    source      TEXT NOT NULL,
    acquired_at REAL NOT NULL
) WITHOUT ROWID;
CREATE INDEX audio_manifest_track ON audio_manifest (track_ref);

-- Raw PutEvents payloads and calls to unknown RPCs, kept for protocol analysis.
CREATE TABLE engine_events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    received_at  REAL NOT NULL,
    peer         TEXT,
    method       TEXT NOT NULL,
    payload      BLOB,
    payload_json TEXT
);

-- Provider track indexes (core/index.py): structured columns for filters and matching,
-- plus an FTS5 table keyed by this table's rowid. Upserts must keep the rowid stable
-- (INSERT ... ON CONFLICT DO UPDATE, never INSERT OR REPLACE).
CREATE TABLE track_index (
    provider     TEXT NOT NULL,
    key          TEXT NOT NULL,
    title        TEXT NOT NULL,
    artist       TEXT NOT NULL DEFAULT '',  -- joined display artists
    album        TEXT,
    genre        TEXT,
    label        TEXT,
    bpm          REAL,
    key_camelot  TEXT,
    isrc         TEXT,
    duration_ms  INTEGER,
    match_artist TEXT NOT NULL DEFAULT '',  -- normalize_for_match(first artist)
    match_title  TEXT NOT NULL DEFAULT '',  -- normalize_for_match(title)
    data         TEXT NOT NULL,             -- Track JSON
    updated_at   REAL NOT NULL,
    PRIMARY KEY (provider, key)
);
CREATE INDEX track_index_isrc ON track_index (provider, isrc);
CREATE INDEX track_index_match ON track_index (provider, match_artist, match_title);

CREATE VIRTUAL TABLE track_index_fts USING fts5(
    text,
    tokenize = 'unicode61 remove_diacritics 2'
);

CREATE TABLE track_index_members (
    provider   TEXT NOT NULL,
    collection TEXT NOT NULL,
    position   INTEGER NOT NULL,
    key        TEXT NOT NULL,
    PRIMARY KEY (provider, collection, position)
) WITHOUT ROWID;
CREATE INDEX track_index_members_key ON track_index_members (provider, key);
