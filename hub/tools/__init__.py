"""External tools the resolvers run (ffmpeg, deno, beatportdl): a pinned catalogue and a
manager that finds, downloads, verifies and installs them. See ``catalog.py`` and
``manager.py``."""

from __future__ import annotations

from hub.tools.catalog import (
    CATALOG,
    TOOL_NAMES,
    HostPlatform,
    ToolError,
    ToolSpec,
    UnsupportedPlatform,
    detect_platform,
)
from hub.tools.manager import (
    InstallResult,
    SmokeCheckFailed,
    ToolChecksumError,
    ToolDisabled,
    ToolDownloadError,
    ToolManager,
    ToolOverride,
    ToolsSettings,
    ToolTooLarge,
    UnsafeArchive,
    prepend_to_path,
)

__all__ = [
    "CATALOG",
    "TOOL_NAMES",
    "HostPlatform",
    "InstallResult",
    "SmokeCheckFailed",
    "ToolChecksumError",
    "ToolDisabled",
    "ToolDownloadError",
    "ToolError",
    "ToolManager",
    "ToolOverride",
    "ToolSpec",
    "ToolTooLarge",
    "ToolsSettings",
    "UnsafeArchive",
    "UnsupportedPlatform",
    "detect_platform",
    "prepend_to_path",
]
