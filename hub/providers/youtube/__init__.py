"""YouTube discovery provider: YouTube Music songs (ytmusicapi) and videos (yt-dlp).

Entry point ``hub.providers.youtube:YouTubeProvider``; config section ``[providers.youtube]``.
"""

from __future__ import annotations

from hub.providers.youtube.provider import PlaylistSpec, YouTubeConfig, YouTubeProvider

__all__ = ["PlaylistSpec", "YouTubeConfig", "YouTubeProvider"]
