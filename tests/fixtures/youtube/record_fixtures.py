"""Re-record the YouTube fixtures from the real services. Run by hand, never by pytest:

    uv run --no-sync python tests/fixtures/youtube/record_fixtures.py

Both libraries change whenever YouTube does; re-record after upgrading ytmusicapi or yt-dlp
and re-run tests/test_youtube_provider.py. Search rankings drift from day to day, so a
re-recording usually means updating the video ids those tests expect. The calls use the
provider's own options, keep 5 results each and drop yt-dlp's internal ``__*`` keys. Both
libraries run unauthenticated, so nothing personal is recorded. HTTPS_PROXY / HTTP_PROXY
are honoured.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

from hub.providers.youtube import ytdlp_backend, ytmusic_backend

OUT = Path(__file__).resolve().parent
QUERIES = {"daft_punk": "daft punk one more time", "camelphat_cola": "camelphat cola"}
PLAYLIST_ID = "OLAK5uy_mz6eafmqdRHSaR4IwG0ll6J6rgv0_ZpGw"  # Daft Punk - Discovery (album)
KEEP = 5


def scrub(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: scrub(v) for k, v in value.items() if not str(k).startswith("__")}
    if isinstance(value, list):
        return [scrub(v) for v in value]
    return value


def dump(name: str, data: Any) -> None:
    path = OUT / name
    path.write_text(json.dumps(scrub(data), indent=2, ensure_ascii=False) + "\n", "utf-8")
    print(f"wrote {path.name}")


def main() -> None:
    session = ytmusic_backend.make_session(timeout_s=20.0, force_ipv4=False)
    client = ytmusic_backend.create_client("en", session)
    for slug, query in QUERIES.items():
        results = client.search(query, filter="songs", limit=KEEP)
        dump(
            f"ytmusic_search_{slug}.json",
            {"query": query, "filter": "songs", "results": results[:KEEP]},
        )
    session.close()

    backend = ytdlp_backend.YtDlpBackend(socket_timeout_s=20.0, log=logging.getLogger("record"))
    for slug, query in QUERIES.items():
        with ytdlp_backend.create_ydl(backend.params(playlist=False)) as ydl:
            dump(
                f"ytdlp_search_{slug}.json",
                ydl.extract_info(f"ytsearch{KEEP}:{query}", download=False),
            )
    with ytdlp_backend.create_ydl(backend.params(playlist=True)) as ydl:
        info = ydl.extract_info(ytdlp_backend.PLAYLIST_URL + PLAYLIST_ID, download=False)
    info["entries"] = list(info.get("entries") or [])[:KEEP]
    dump("ytdlp_playlist.json", info)


if __name__ == "__main__":
    main()
