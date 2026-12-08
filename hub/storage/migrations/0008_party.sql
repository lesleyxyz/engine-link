-- Party mode (hub/party/store.py, docs/party.md): song requests from the dance floor.
-- One row per party in party_sessions; the current one has ended_at NULL (at most one).
-- Guests, requests and their supporters belong to one party: a new party starts empty,
-- and its guests must join again (a guest is found by token hash AND session).
CREATE TABLE party_sessions (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    title        TEXT NOT NULL,
    code         TEXT NOT NULL,     -- the party code the QR link carries (?k=...)
    started_at   REAL NOT NULL,
    ended_at     REAL,              -- NULL: the current party
    paused       INTEGER NOT NULL DEFAULT 0,  -- 1: the DJ paused requests
    announcement TEXT               -- the DJ's message to every guest
);
-- At most one current party: every open row has the same index value.
CREATE UNIQUE INDEX party_sessions_current ON party_sessions ((ended_at IS NULL))
    WHERE ended_at IS NULL;

CREATE TABLE party_guests (
    id              TEXT PRIMARY KEY,  -- SHA-256 (hex) of the guest's cookie token, never the token
    session_id      INTEGER NOT NULL REFERENCES party_sessions (id) ON DELETE CASCADE,
    name            TEXT NOT NULL,
    blocked         INTEGER NOT NULL DEFAULT 0,
    created_at      REAL NOT NULL,
    last_seen_at    REAL NOT NULL,     -- updated at most once a minute
    last_request_at REAL               -- the cooldown's start; kept when a request is withdrawn
);
CREATE INDEX party_guests_session ON party_guests (session_id, created_at);

-- One row per song and party. The track is stored as requested (Track JSON, with the BPM
-- and key shown then), so the queue never needs a provider. isrc and match_key find the
-- same song from another provider: a second request of it becomes a vote.
CREATE TABLE party_requests (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id INTEGER NOT NULL REFERENCES party_sessions (id) ON DELETE CASCADE,
    track_ref  TEXT NOT NULL,
    isrc       TEXT,                -- upper case, alphanumerics only
    match_key  TEXT,                -- folded "first artist - title mix" ("original mix" left out)
    track_json TEXT NOT NULL,
    status     TEXT NOT NULL DEFAULT 'queued'
               CHECK (status IN ('queued', 'played', 'declined', 'withdrawn')),
    pinned     INTEGER NOT NULL DEFAULT 0,  -- 1: the DJ put it on top ("NEXT")
    dj_note    TEXT,                -- the DJ's note to the requesters when declining
    created_at REAL NOT NULL,       -- queue order among equal votes (a requeue resets it)
    updated_at REAL NOT NULL,
    played_at  REAL,
    UNIQUE (session_id, track_ref)
);
CREATE INDEX party_requests_status ON party_requests (session_id, status);
CREATE INDEX party_requests_isrc ON party_requests (session_id, isrc) WHERE isrc IS NOT NULL;
CREATE INDEX party_requests_match ON party_requests (session_id, match_key)
    WHERE match_key IS NOT NULL;

-- Who backs a request: 'request' (asked for it, with an optional message) or 'vote' (an
-- upvote). One row per guest and request; the request's votes are its rows. A request
-- whose last requester withdraws (with no votes left) becomes 'withdrawn'. A rowid
-- table: supporters within one clock tick keep their arrival order (rowid).
CREATE TABLE party_supporters (
    request_id INTEGER NOT NULL REFERENCES party_requests (id) ON DELETE CASCADE,
    guest_id   TEXT NOT NULL REFERENCES party_guests (id) ON DELETE CASCADE,
    kind       TEXT NOT NULL CHECK (kind IN ('request', 'vote')),
    message    TEXT,
    created_at REAL NOT NULL,
    PRIMARY KEY (request_id, guest_id)
);
CREATE INDEX party_supporters_guest ON party_supporters (guest_id, kind);
