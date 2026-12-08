"""Artwork thumbnails (hub/core/artwork.py): make_thumbnail with real Pillow, and the
ArtworkService caches, budgets, negative caching, single flight and bounded concurrency,
through the real registry with a scripted provider."""

from __future__ import annotations

import asyncio
import io
import struct
import time
import zlib
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from PIL import Image

from hub.config import HubConfig
from hub.core.artwork import (
    MAX_SOURCE_PIXELS,
    NEGATIVE_TTL_S,
    ArtworkService,
    artwork_key,
    make_thumbnail,
)
from hub.core.models import ArtworkRef, Capability
from hub.core.registry import ProviderRegistry
from tests.test_tree import (
    LOG,
    ScriptedProvider,
    Stack,
    eventually,
    open_stack,
    png_bytes,
    scripted,
)


def decode(data: bytes) -> Image.Image:
    img = Image.open(io.BytesIO(data))
    img.load()
    return img


def encode(img: Image.Image, fmt: str, **kw: object) -> bytes:
    buf = io.BytesIO()
    img.save(buf, format=fmt, **kw)
    return buf.getvalue()


def close_to(pixel: object, expected: tuple[int, int, int], tolerance: int = 40) -> bool:
    assert isinstance(pixel, tuple)
    return all(abs(int(a) - b) <= tolerance for a, b in zip(pixel[:3], expected, strict=True))


RED, BLUE, WHITE = (220, 20, 20), (20, 20, 220), (255, 255, 255)


# --------------------------------------------------------------------------------------
# make_thumbnail
# --------------------------------------------------------------------------------------


def test_wide_image_is_centre_cropped_and_resized() -> None:
    img = Image.new("RGB", (800, 400), BLUE)
    img.paste(RED, (200, 0, 600, 400))  # the centre square is red, the sides blue
    thumb = make_thumbnail(encode(img, "PNG"))
    assert thumb is not None and thumb[:2] == b"\xff\xd8"
    out = decode(thumb)
    assert out.format == "JPEG" and out.mode == "RGB" and out.size == (200, 200)
    for xy in ((2, 100), (197, 100), (100, 2), (100, 197)):
        assert close_to(out.getpixel(xy), RED)  # no blue strips: they were cropped away


def test_tall_image_is_centre_cropped() -> None:
    img = Image.new("RGB", (300, 900), BLUE)
    img.paste(RED, (0, 300, 300, 600))
    out = decode(make_thumbnail(encode(img, "JPEG", quality=95)) or b"")
    assert out.size == (200, 200)
    assert close_to(out.getpixel((100, 5)), RED) and close_to(out.getpixel((100, 194)), RED)


def test_output_is_baseline_jpeg() -> None:
    thumb = make_thumbnail(encode(Image.new("RGB", (400, 400), RED), "JPEG", progressive=True))
    assert thumb is not None
    out = decode(thumb)
    assert out.format == "JPEG"
    assert "progressive" not in out.info and "progression" not in out.info


def test_small_images_are_not_upscaled() -> None:
    out = decode(make_thumbnail(encode(Image.new("RGB", (50, 30), RED), "PNG")) or b"")
    assert out.size == (30, 30)


def test_size_and_quality_parameters() -> None:
    img = Image.effect_noise((600, 600), 80).convert("RGB")
    small = make_thumbnail(encode(img, "PNG"), size_px=64, quality=30)
    large = make_thumbnail(encode(img, "PNG"), size_px=64, quality=95)
    assert small is not None and large is not None
    assert decode(small).size == (64, 64)
    assert len(small) < len(large)


def test_alpha_is_flattened_onto_white() -> None:
    img = Image.new("RGBA", (300, 300), (0, 0, 0, 0))  # fully transparent black
    img.paste((220, 20, 20, 255), (100, 100, 200, 200))
    out = decode(make_thumbnail(encode(img, "PNG")) or b"")
    assert out.mode == "RGB"
    assert close_to(out.getpixel((5, 5)), WHITE)
    assert close_to(out.getpixel((100, 100)), RED)


def test_palette_png_with_a_transparent_index() -> None:
    img = Image.new("P", (120, 120), 0)
    img.putpalette([0, 0, 0, *BLUE] + [0] * (256 * 3 - 6))
    img.paste(1, (0, 0, 60, 120))  # left half blue; index 0 (black) is transparent
    data = encode(img, "PNG", transparency=0)
    out = decode(make_thumbnail(data) or b"")
    assert out.size == (120, 120)
    assert close_to(out.getpixel((110, 60)), WHITE)
    assert close_to(out.getpixel((10, 60)), BLUE)


def test_webp_with_alpha() -> None:
    img = Image.new("RGBA", (120, 120), (0, 0, 0, 0))
    img.paste((*BLUE, 255), (0, 0, 60, 120))
    out = decode(make_thumbnail(encode(img, "WEBP", lossless=True)) or b"")
    assert out.size == (120, 120)
    assert close_to(out.getpixel((110, 60)), WHITE)
    assert close_to(out.getpixel((10, 60)), BLUE)


def test_cmyk_jpeg_becomes_rgb() -> None:
    img = Image.new("RGB", (400, 400), RED).convert("CMYK")
    data = encode(img, "JPEG")
    assert decode(data).mode == "CMYK"
    out = decode(make_thumbnail(data) or b"")
    assert out.mode == "RGB" and out.size == (200, 200)
    assert close_to(out.getpixel((100, 100)), RED, tolerance=60)


def test_grayscale_and_gif() -> None:
    gray = decode(make_thumbnail(encode(Image.new("L", (300, 200), 128), "PNG")) or b"")
    assert gray.mode == "RGB" and gray.size == (200, 200)
    gif = decode(make_thumbnail(encode(Image.new("RGB", (100, 100), RED), "GIF")) or b"")
    assert gif.size == (100, 100)


def test_exif_orientation_is_applied() -> None:
    img = Image.new("RGB", (300, 100), RED)
    img.paste(BLUE, (0, 50, 300, 100))  # top half red, bottom half blue
    exif = Image.Exif()
    exif[0x0112] = 6  # display rotated 90 degrees clockwise
    data = encode(img, "JPEG", exif=exif.tobytes(), quality=95)
    out = decode(make_thumbnail(data) or b"")
    assert out.size == (100, 100)
    # Rotated clockwise, the blue bottom half becomes the left side.
    assert close_to(out.getpixel((10, 20)), BLUE)
    assert close_to(out.getpixel((90, 20)), RED)


def test_big_jpeg_is_decoded_at_a_reduced_scale() -> None:
    data = encode(Image.new("RGB", (4000, 3000), RED), "JPEG")
    out = decode(make_thumbnail(data) or b"")
    assert out.size == (200, 200)


def png_header_only(width: int, height: int) -> bytes:
    """A PNG claiming ``width`` x ``height`` with a tiny (invalid) image body: only the
    header is ever read before the size check."""

    def chunk(kind: bytes, payload: bytes) -> bytes:
        return (
            struct.pack(">I", len(payload))
            + kind
            + payload
            + struct.pack(">I", zlib.crc32(kind + payload) & 0xFFFFFFFF)
        )

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", ihdr)
        + chunk(b"IDAT", zlib.compress(b"\0" * 16))
        + chunk(b"IEND", b"")
    )


@pytest.mark.parametrize(
    "size",
    [
        (7000, 7000),  # above our limit, below Pillow's own bomb warning
        (60_000, 60_000),  # Pillow itself refuses this one
        (MAX_SOURCE_PIXELS + 1, 1),
    ],
)
def test_huge_dimensions_are_refused(size: tuple[int, int]) -> None:
    started = time.perf_counter()
    assert make_thumbnail(png_header_only(*size)) is None
    assert time.perf_counter() - started < 1.0  # refused from the header, nothing decoded


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"garbage bytes, not an image",
        b"\xff\xd8\xff\xe0" + b"\0" * 20,  # a JPEG that stops after its first marker
        png_bytes()[:40],  # truncated PNG
        b"%PDF-1.4 not an image",
        b"\x00\x00\x01\x00",  # an ICO header: not a format covers come in
    ],
)
def test_garbage_bytes_give_none(data: bytes) -> None:
    assert make_thumbnail(data) is None


def test_bad_parameters_give_none() -> None:
    assert make_thumbnail(png_bytes(), size_px=0) is None


# --------------------------------------------------------------------------------------
# ArtworkService
# --------------------------------------------------------------------------------------


class World:
    def __init__(
        self,
        stack: Stack,
        registry: ProviderRegistry,
        provider: ScriptedProvider,
        config: HubConfig,
    ) -> None:
        self.stack = stack
        self.registry = registry
        self.provider = provider
        self.config = config
        self.service = ArtworkService(
            db=stack.db,
            registry=registry,
            background=stack.bg,
            clock=stack.clock,
            log=LOG,
            config=config,
        )

    def again(self) -> ArtworkService:
        """A second service on the same database (a restart)."""
        return ArtworkService(
            db=self.stack.db,
            registry=self.registry,
            background=self.stack.bg,
            clock=self.stack.clock,
            log=LOG,
            config=self.config,
        )


@pytest.fixture
async def world(tmp_path: Path) -> AsyncIterator[World]:
    async with open_stack(tmp_path) as stack:
        provider = scripted("art", capabilities=frozenset({Capability.ARTWORK}))
        config = HubConfig()
        registry = await stack.registry({"art": provider}, config)
        yield World(stack, registry, provider, config)


def ref(key: str, provider: str = "art") -> ArtworkRef:
    return ArtworkRef(provider=provider, key=key, url=f"https://img.example/{key}")


async def test_get_many_fetches_resizes_and_caches(world: World) -> None:
    service, provider = world.service, world.provider
    provider.images["big"] = encode(Image.new("RGB", (640, 480), RED), "PNG")
    refs = [ref("big"), ref("small"), None, ref("big")]
    got = await service.get_many(refs, budget_s=5.0)
    assert set(got) == {"art:big", "art:small"}
    assert decode(got["art:big"]).size == (200, 200)
    assert decode(got["art:small"]).size == (48, 48)
    assert provider.calls["artwork"] == 2  # duplicates collapse

    again = await service.get_many(refs, budget_s=0.0)
    assert again == got and provider.calls["artwork"] == 2  # from memory
    assert await service.get_cached(ref("big")) == got["art:big"]

    rows = await world.stack.db.fetchall(
        "SELECT key, data, created_at, expires_at FROM artwork ORDER BY key"
    )
    assert [r["key"] for r in rows] == ["art:big", "art:small"]
    now = world.stack.clock.time()
    assert all(r["expires_at"] == now + world.config.cache.ttl_artwork_s for r in rows)

    restarted = world.again()  # a new process: answered from the table, not the provider
    assert await restarted.get_cached(ref("small")) == got["art:small"]
    assert await restarted.get_many([ref("big")], budget_s=0.0) == {"art:big": got["art:big"]}
    assert provider.calls["artwork"] == 2


async def test_artwork_key() -> None:
    assert artwork_key(ArtworkRef(provider="beatport", key="a/b:c")) == "beatport:a/b:c"


async def test_versions_say_what_is_cached_without_reading_images(world: World) -> None:
    service, provider, clock = world.service, world.provider, world.stack.clock
    provider.images["none"] = None
    assert await service.versions([ref("a"), ref("none"), None]) == {}  # nothing cached yet
    await service.get_many([ref("a"), ref("none")], budget_s=5.0)
    made = clock.time()
    versions = await service.versions([ref("a"), ref("none"), ref("unknown"), ref("a")])
    assert versions == {"art:a": format(int(made * 1000), "x"), "art:none": None}
    assert await world.again().versions([ref("a")]) == {"art:a": versions["art:a"]}  # restart
    # A thumbnail made again has a new version; an expired miss is unknown again.
    clock.advance(NEGATIVE_TTL_S + 1)
    assert await service.versions([ref("none")]) == {}
    clock.advance(world.config.cache.ttl_artwork_s)
    assert await service.versions([ref("a")]) == {}
    await service.get_many([ref("a")], budget_s=5.0)
    again = await service.versions([ref("a")])
    assert again["art:a"] not in (None, versions["art:a"])


async def test_budget_returns_what_is_ready_and_the_rest_lands_later(world: World) -> None:
    service, provider = world.service, world.provider
    gate = asyncio.Event()
    provider.gates["artwork:slow"] = gate
    await service.get_many([ref("ready")], budget_s=5.0)
    started = time.perf_counter()
    got = await service.get_many([ref("ready"), ref("slow")], budget_s=0.1)
    assert 0.08 <= time.perf_counter() - started < 0.5
    assert set(got) == {"art:ready"}
    assert await service.get_cached(ref("slow")) is None
    gate.set()
    await world.stack.bg.wait_idle(timeout=5.0)  # the late fetch is tracked background work
    assert await service.get_cached(ref("slow")) is not None
    calls = provider.calls["artwork"]
    assert set(await service.get_many([ref("slow")], budget_s=0.0)) == {"art:slow"}
    assert provider.calls["artwork"] == calls


async def test_zero_budget_still_starts_the_fetch(world: World) -> None:
    got = await world.service.get_many([ref("x")], budget_s=0.0)
    assert got == {}
    await world.service.wait_idle(timeout=5.0)
    assert await world.service.get_cached(ref("x")) is not None


async def test_misses_are_cached_for_six_hours(world: World) -> None:
    service, provider, clock = world.service, world.provider, world.stack.clock
    provider.images["none"] = None
    provider.images["junk"] = b"not an image"
    got = await service.get_many([ref("none"), ref("junk")], budget_s=5.0)
    assert got == {} and provider.calls["artwork"] == 2
    rows = await world.stack.db.fetchall("SELECT key, data, expires_at FROM artwork")
    assert {r["key"] for r in rows} == {"art:none", "art:junk"}
    assert all(r["data"] is None and r["expires_at"] == clock.time() + NEGATIVE_TTL_S for r in rows)

    assert await service.get_cached(ref("none")) is None
    assert await service.get_many([ref("none"), ref("junk")], budget_s=5.0) == {}
    assert provider.calls["artwork"] == 2  # not refetched

    clock.advance(NEGATIVE_TTL_S + 1)
    provider.images["none"] = png_bytes()
    got = await service.get_many([ref("none")], budget_s=5.0)
    assert set(got) == {"art:none"} and provider.calls["artwork"] == 3


async def test_failures_and_incapable_providers_are_misses(world: World) -> None:
    from hub.providers.base import ProviderUnavailable

    world.provider.fail["artwork:broken"] = ProviderUnavailable("cdn down")
    got = await world.service.get_many([ref("broken"), ref("x", provider="nobody")], budget_s=5.0)
    assert got == {}
    rows = await world.stack.db.fetchall("SELECT key, data FROM artwork ORDER BY key")
    assert [(r["key"], r["data"]) for r in rows] == [("art:broken", None), ("nobody:x", None)]


async def test_concurrent_requests_share_one_fetch(world: World) -> None:
    gate = asyncio.Event()
    world.provider.gates["artwork:shared"] = gate
    first = asyncio.ensure_future(world.service.get_many([ref("shared")], budget_s=5.0))
    second = asyncio.ensure_future(world.service.get_many([ref("shared")], budget_s=5.0))
    await eventually(lambda: world.provider.calls["artwork"] == 1)
    gate.set()
    a, b = await asyncio.gather(first, second)
    assert a == b and set(a) == {"art:shared"}
    assert world.provider.calls["artwork"] == 1


async def test_fetch_concurrency_is_bounded(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ArtworkService, "max_concurrent_fetches", 2)
    service = world.again()
    gate = asyncio.Event()
    world.provider.gates["artwork"] = gate
    task = asyncio.ensure_future(service.get_many([ref(f"k{n}") for n in range(6)], budget_s=5.0))
    await eventually(lambda: world.provider.calls["artwork"] == 2)
    await asyncio.sleep(0.05)
    assert world.provider.calls["artwork"] == 2
    gate.set()
    got = await task
    assert len(got) == 6 and world.provider.calls["artwork"] == 6


async def test_gc_deletes_expired_rows(world: World) -> None:
    service, clock = world.service, world.stack.clock
    world.provider.images["miss"] = None
    await service.get_many([ref("hit"), ref("miss")], budget_s=5.0)
    assert await service.gc() == 0
    clock.advance(NEGATIVE_TTL_S + 1)
    assert await service.gc() == 1  # the cached miss
    assert await service.get_cached(ref("hit")) is not None
    clock.advance(world.config.cache.ttl_artwork_s)
    assert await service.gc() == 1
    assert await service.get_cached(ref("hit")) is None  # memory is pruned too


async def test_memory_is_bounded(world: World) -> None:
    config = HubConfig.model_validate({"cache": {"memory_items": 2}})
    service = ArtworkService(
        db=world.stack.db,
        registry=world.registry,
        background=world.stack.bg,
        clock=world.stack.clock,
        log=LOG,
        config=config,
    )
    await service.get_many([ref(f"m{n}") for n in range(4)], budget_s=5.0)
    assert len(service._mem) == 2
    # Evicted ones still come back from the table.
    assert await service.get_cached(ref("m0")) is not None
