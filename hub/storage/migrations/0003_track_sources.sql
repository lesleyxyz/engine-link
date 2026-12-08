-- Where each track's audio comes from, for the comment column ("[SP] ← YT"): the resolver
-- that acquired it (ytmatch, beatportdl, ...) or matched it to an owned file (local). Kept
-- apart from audio_links because a stream-on-load WAV is linked "via wavstream" while its
-- audio came from another resolver, and an owned-file match has no link at all.
CREATE TABLE track_sources (
    track_ref  TEXT PRIMARY KEY,
    resolver   TEXT NOT NULL,
    updated_at REAL NOT NULL
) WITHOUT ROWID;

-- Seeded from what earlier versions recorded: finished acquisitions first, then the audio
-- links, which name the resolver more precisely. Local tracks are their own source.
INSERT OR REPLACE INTO track_sources (track_ref, resolver, updated_at)
    SELECT track_ref, last_resolver, updated_at FROM acquisition_jobs
    WHERE status = 'done' AND last_resolver IS NOT NULL AND last_resolver <> 'cache'
      AND track_ref NOT LIKE 'local:%';

INSERT OR REPLACE INTO track_sources (track_ref, resolver, updated_at)
    SELECT track_ref, via, linked_at FROM audio_links
    WHERE via NOT IN ('cache', 'wavstream') AND track_ref NOT LIKE 'local:%';
