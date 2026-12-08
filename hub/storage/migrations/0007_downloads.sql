-- Downloads (core/downloads.py): the lists `hub get` fetched into the audio cache. Each list
-- is one playlist in the Downloads folder, its node ref `hub/downloads/<id>`; its items are
-- the source's tracks in source order with how each one's download went. Removing a list
-- (`hub get --remove`) deletes its items; the downloaded files stay in the audio cache.
CREATE TABLE download_lists (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,  -- never reused: the node ref stays unique
    list_key   TEXT NOT NULL UNIQUE,  -- "beatport:chart:906807", or "name:<name>" (--name)
    name       TEXT NOT NULL,         -- the playlist's title on the player
    title      TEXT NOT NULL,         -- the source's own title
    sources    TEXT NOT NULL,         -- JSON list of the links it was fetched from
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE download_items (
    list_id    INTEGER NOT NULL REFERENCES download_lists (id) ON DELETE CASCADE,
    position   INTEGER NOT NULL,      -- source order, from 0
    track_ref  TEXT NOT NULL,
    status     TEXT NOT NULL DEFAULT 'pending',  -- pending, downloaded, had, failed
    resolver   TEXT,                  -- where its audio came from
    note       TEXT,                  -- why it failed
    updated_at REAL NOT NULL,
    PRIMARY KEY (list_id, position)
);
CREATE INDEX download_items_ref ON download_items (track_ref);
