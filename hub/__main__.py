"""``python -m hub``: the same as the ``hub`` command (``hub.main.cli``)."""

from __future__ import annotations

import sys

from hub.main import cli

if __name__ == "__main__":
    sys.exit(cli())
