"""Spotify provider: anonymous catalog search through the web player, plus the user's own
Liked Songs and playlists through the official Web API after ``hub spotify-login``.
Entry point: ``hub.providers.spotify:SpotifyProvider``.

``interactive_login`` and ``logout`` are what the ``hub spotify-login`` CLI calls.
"""

from __future__ import annotations

from hub.providers.spotify.auth import interactive_login, logout
from hub.providers.spotify.provider import SpotifyConfig, SpotifyProvider

__all__ = ["SpotifyConfig", "SpotifyProvider", "interactive_login", "logout"]
