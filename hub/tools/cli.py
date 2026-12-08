"""``hub tools status|install|update [NAME ...]``: the command behind the CLI verb.

``hub/main.py`` owns argument parsing; it builds a ``ToolManager`` and calls
``tools_command``. Output is plain text, one line per tool.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any, Literal

from hub.tools.catalog import ToolError
from hub.tools.manager import ToolManager

Action = Literal["status", "install", "update"]
PARTY_ONLY = frozenset({"cloudflared"})  # installed by `hub run --party` or by name


def format_status(rows: Sequence[dict[str, Any]]) -> str:
    """``status()`` rows as an aligned table."""
    header = ("tool", "source", "version", "pinned", "path")
    table = [header]
    for row in rows:
        version = row["version"] or "-"
        if row.get("update_available"):
            version += " (update available)"
        path = row["path"] or "-"
        if row.get("note"):
            path = f"{path}  [{row['note']}]"
        table.append(
            (
                row["name"],
                row["source"] if row.get("enabled", True) else "disabled",
                version,
                row.get("pinned_version") or "-",
                path,
            )
        )
    widths = [max(len(r[i]) for r in table) for i in range(len(header) - 1)]
    lines = []
    for r in table:
        cells = [r[i].ljust(widths[i]) for i in range(len(widths))]
        lines.append("  ".join([*cells, r[-1]]).rstrip())
    return "\n".join(lines)


async def tools_command(
    manager: ToolManager,
    action: Action,
    names: Sequence[str] = (),
    *,
    force: bool = False,
    out: Callable[[str], None] = print,
) -> int:
    """Run one ``hub tools`` action; returns the process exit status (1: a tool failed)."""
    targets = list(names) or [n for n in manager.names if manager.settings.tool(n).enabled]
    if action == "update" and not names:
        # A plain update leaves out a missing tool only a party needs.
        missing = {r["name"] for r in manager.status() if r["source"] == "missing"}
        targets = [n for n in targets if not (n in PARTY_ONLY and n in missing)]
    if action == "status":
        rows = [r for r in manager.status() if not names or r["name"] in names]
        out(format_status(rows))
        return 0
    failed = 0
    for name in targets:
        try:
            if action == "install":
                result = await manager.install(name, force=force)
            else:
                result = await manager.update(name)
        except ToolError as exc:
            failed += 1
            out(f"{name}: failed: {exc}")
            continue
        what = "installed" if result.changed else "up to date"
        out(f"{name} {result.version}: {what} ({result.path})")
    return 1 if failed else 0
