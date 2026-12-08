-- History (core/plays.py): every track a player loaded onto a deck (HubCore.track_loading,
-- the edge's LoadObserver), in load order. The tree shows one playlist per day, grouped per
-- month. `day` is fixed when the load is recorded (local time, [history] day_starts_at),
-- so changing the setting later never moves old loads to another day.
CREATE TABLE play_history (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,  -- load order
    track_ref TEXT NOT NULL,
    peer      TEXT,             -- the player's address, "ip:port"
    deck      INTEGER,          -- NULL: the load event does not say (EAAS GetTrack names none)
    loaded_at REAL NOT NULL,    -- epoch seconds
    day       TEXT NOT NULL     -- "YYYY-MM-DD"
);
CREATE INDEX play_history_day ON play_history (day, id);
CREATE INDEX play_history_track ON play_history (track_ref, loaded_at);
