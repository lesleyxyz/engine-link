"""QR codes for the guest link (segno).

- ``qr_svg(data)``: a standalone SVG document for the DJ page and the poster. Error
  correction is at least M (segno raises it for free when the code stays the same size),
  with a four-module quiet zone. The SVG has a ``viewBox`` and no width or height, so CSS
  sizes it; black modules on a white background, drawn with crisp edges so no hairline
  seams appear between module rows when it is scaled.
- ``qr_terminal(data)``: the same code as text for ``hub run``'s console, two module rows
  per line with half blocks (``▀ ▄ █``). The light modules are the drawn ones, so it reads
  on a dark console. Print it to a stream that can encode UTF-8 (a cp1252 Windows
  console cannot).

Never a Micro QR code: phone cameras do not all read them.
"""

from __future__ import annotations

import io

import segno

QUIET_ZONE = 4  # modules of light border around the code (the standard's minimum)


def _code(data: str) -> segno.QRCode:
    return segno.make(data, error="m", micro=False)


def qr_svg(data: str) -> str:
    """``data`` as a standalone SVG document (XML declaration included)."""
    out = io.BytesIO()
    _code(data).save(
        out,
        kind="svg",
        scale=1,
        border=QUIET_ZONE,
        dark="#000",
        light="#fff",
        xmldecl=True,
        svgns=True,
        omitsize=True,  # viewBox only: the page decides how big it is
        svgclass=None,
        lineclass=None,
        encoding="utf-8",
    )
    svg = out.getvalue().decode("utf-8")
    return svg.replace("<svg ", '<svg shape-rendering="crispEdges" ', 1)


def qr_terminal(data: str) -> str:
    """``data`` as half-block text lines (no trailing newline)."""
    out = io.StringIO()
    _code(data).terminal(out=out, border=QUIET_ZONE, compact=True)
    return out.getvalue().rstrip("\n")
