"""The loopback bridge the Go ``hub-edge`` calls (docs/bridge-api.md).

The edge speaks Engine's protocol to the players; the Python core answers it over this
JSON-over-HTTP API on ``127.0.0.1``. ``BridgeServer`` serves it on top of ``CoreAPI``.
"""

from __future__ import annotations

from hub.bridge.server import API_PREFIX, BUDGET_HEADER, BridgeServer, edge_environment

__all__ = ["API_PREFIX", "BUDGET_HEADER", "BridgeServer", "edge_environment"]
