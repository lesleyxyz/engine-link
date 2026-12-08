"""Beatport provider: catalog search, Top 100s and charts through API v4 with the user's own
Beatport account. Entry point ``hub.providers.beatport:BeatportProvider``."""

from hub.providers.beatport.provider import BeatportConfig, BeatportProvider

__all__ = ["BeatportConfig", "BeatportProvider"]
