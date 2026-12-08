# Spotify provider fixtures

Everything here is synthetic: no real account data, tokens or cookies. Track ids are
made-up 22-character ids (`0000000000000000000001`, ...) unless a test needs a realistic
one.

Official Web API (`api/`, see `tests/test_spotify_mapping.py`):

- `api/track.json` - one track object as `GET /tracks/{id}`, `/search`, `/me/tracks` and
  `/playlists/{id}/items` return it (shape from Spotify's Web API reference, checked on
  2026-10-25): `external_ids.isrc`, `album.images` (640/300/64 px), a day-precise
  `release_date`, a `" - Extended Mix"` title.

The rest of the Web API is served by `FakeSpotify` in `tests/test_spotify_fakes.py`, a
`requests` transport adapter for spotipy (respx cannot intercept `requests`) standing in
for accounts.spotify.com and api.spotify.com with the February 2026 rules: playlist entries
carry `item`, `/playlists/{id}/items` answers 403 for playlists the user neither owns nor
collaborates on, `/search` refuses `limit` above 10, PKCE codes are checked against the
`code_challenge` of the authorize URL and refresh tokens rotate.

ReccoBeats (`reccobeats/`, see `tests/test_spotify_features.py`):
`audio_features.json` is `GET https://api.reccobeats.com/v1/audio-features?ids=...` in
the shape the live API answered on 2026-10-25 (`content[]` with `href`
`https://open.spotify.com/track/<id>`, `tempo`, `key`, `mode`; unknown ids absent, order
not guaranteed), with made-up ids, plus an entry nobody asked for. The live API refuses
more than 40 ids (HTTP 400 "size must be between 1 and 40").

Web player (`web/`, see `tests/test_spotify_webapi.py`): the web player page
(`home.html`, with a base64 `appServerConfig`), a main bundle and one chunk with
persisted-query hashes (`searchDesktop` and `fetchPlaylist` in the bundle, `getTrack` in
the track chunk), the token, client-token, `searchDesktop`, `getTrack` and `fetchPlaylist`
answers, and error bodies. These follow SpotAPI's parsing paths
(Aran404/SpotAPI@cb862571574e1ddbf5f8975f58a4f61a0e3d2050) and are best knowledge, not
ground truth: the live token endpoint was never probed. Only `home.html`'s structure
(base64 `appServerConfig` with `clientVersion`, a `web-player/web-player.<hash>.js`
script, duplicated `sp_t` Set-Cookie headers) was checked against the live page.

The account data export fixtures (`export_*/`) were removed on 2026-10-25 with the export
support; they are in `.archive/spotify-export-2026-10-25.zip`.
