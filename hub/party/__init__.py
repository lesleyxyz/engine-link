"""Song requests from the dance floor (docs/party.md).

Guests open the guest page through a QR code (served over a cloudflared tunnel, so a
venue's firewall does not matter), give their name, search the hub's providers and
request songs. Requests become the "Requests" playlist on the players, ordered by votes,
with the requesters and their messages in the comment column; their audio is fetched at
once through the normal acquisition chain. The DJ page (loopback only) moderates: decline,
mark played, block a guest, pause requests, announce, start a new party, show the QR.

- ``models.py``: what the parts exchange (the HTTP API's JSON, the core interfaces).
- ``store.py``: SQLite tables (migration ``0008_party.sql``).
- ``service.py``: ``PartyService``, the rules (limits, votes, merging, fit hints).
- ``fit.py``: BPM and key compatibility (Camelot wheel).
- ``web.py``: the guest server and the DJ server (aiohttp).
- ``tunnel.py``: the supervised cloudflared process.
- ``qr.py``: QR codes (SVG, terminal).
- ``static/``: the guest page, the DJ page and the poster.
"""
