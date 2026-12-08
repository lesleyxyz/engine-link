"""Download fallbacks per search provider (chain.FALLBACK_ORDER, ``is_fallback``): each
track tries its own service first; a YouTube track tries another upload and then Beatport
only after its own video failed for good."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, cast

from hub.config import HubConfig
from hub.core.background import BackgroundTasks
from hub.core.models import Track
from hub.resolve.base import AcquisitionFailed, BaseResolver, NotAcquirable, StreamHint
from hub.resolve.chain import ResolverChain
from tests.fakes import FakeClock, thread_runner
from tests.test_resolver_chain_phase2 import FakeSource

ORDER = ["cache", "beatportdl", "ytdlp", "ytmatch"]  # the recommended [resolve] order


class Shelf(BaseResolver):
    """The cache resolver: serves what the fakes "acquired"."""

    id = "cache"

    def __init__(self, store: dict[str, FakeSource]) -> None:
        super().__init__()
        self.store = store

    async def resolve(self, track: Track) -> FakeSource | None:
        return self.store.get(track.ref)


class Fake(BaseResolver):
    def __init__(
        self,
        rid: str,
        calls: list[str],
        store: dict[str, FakeSource],
        providers: set[str],
        *,
        fallback_for: set[str] = frozenset(),  # type: ignore[assignment]
        hint: StreamHint | None = None,
    ) -> None:
        super().__init__()
        self.rid, self.calls, self.store = rid, calls, store
        self.providers, self.fallback_for, self.hint = providers, fallback_for, hint
        self.error: Exception | None = None

    def handles(self, track: Track) -> bool:
        return track.provider in self.providers

    def is_fallback(self, track: Track) -> bool:
        return track.provider in self.fallback_for

    def stream_hint(self, track: Track) -> StreamHint | None:
        return self.hint

    async def prepare(self, track: Track) -> None:
        self.calls.append(self.rid)
        if self.error is not None:
            raise self.error
        self.store[track.ref] = FakeSource(tag=self.rid)


def setup(tmp_path: Path) -> tuple[ResolverChain, dict[str, Fake], list[str]]:
    calls: list[str] = []
    store: dict[str, FakeSource] = {}
    fakes = {
        "beatportdl": Fake(
            "beatportdl",
            calls,
            store,
            {"beatport", "spotify", "youtube"},
            fallback_for={"youtube"},
            hint=StreamHint("aac", 256.0),
        ),
        "ytdlp": Fake("ytdlp", calls, store, {"youtube"}, hint=StreamHint("aac", 130.0)),
        "ytmatch": Fake(
            "ytmatch", calls, store, {"beatport", "spotify", "youtube"}, fallback_for={"youtube"}
        ),
    }
    resolvers: dict[str, Any] = {"cache": Shelf(store), **fakes}
    chain = ResolverChain(
        config=HubConfig.model_validate({"resolve": {"order": ORDER, "prepare_workers": 1}}),
        clock=FakeClock(),
        log=logging.getLogger("test.fallbacks"),
        runner=thread_runner,
        data_dir=tmp_path / "data",
        background=cast(BackgroundTasks, object()),
        index_for=lambda provider: None,
        factories={rid: (lambda r=r: r) for rid, r in resolvers.items()},
    )
    return chain, fakes, calls


def track(provider: str) -> Track:
    return Track(provider=provider, key="k1", title="T", artists=["A"], duration_ms=200_000)


async def test_each_provider_tries_its_own_service_first(tmp_path: Path) -> None:
    chain, fakes, calls = setup(tmp_path)
    await chain.start()
    try:
        assert [rid for rid, _ in chain.order_for(track("youtube"))] == [
            "cache", "ytdlp", "ytmatch", "beatportdl",
        ]  # fmt: skip
        assert [rid for rid, _ in chain.order_for(track("spotify"))] == ORDER
        # YouTube: the video, then another upload, then Beatport, on permanent failures.
        fakes["ytdlp"].error = NotAcquirable("video unavailable")
        fakes["ytmatch"].error = NotAcquirable("no other upload")
        outcome = await chain.acquire_now(track("youtube"))
        assert outcome is not None and (outcome.status, outcome.resolver) == (
            "resolved",
            "beatportdl",
        )
        assert calls == ["ytdlp", "ytmatch", "beatportdl"]
        # Beatport: beatportdl, then the YouTube match.
        calls.clear()
        fakes["beatportdl"].error = NotAcquirable("not on your plan")
        fakes["ytmatch"].error = None
        outcome = await chain.acquire_now(track("beatport"))
        assert outcome is not None and outcome.resolver == "ytmatch"
        assert calls == ["beatportdl", "ytmatch"]
        # The stream-on-load hint is the track's own service's.
        assert chain.stream_hint(track("youtube")) == StreamHint("aac", 130.0)
        assert chain.stream_hint(track("spotify")) == StreamHint("aac", 256.0)
    finally:
        await chain.stop()


async def test_a_passing_failure_of_the_video_never_falls_back(tmp_path: Path) -> None:
    chain, fakes, calls = setup(tmp_path)
    await chain.start()
    try:
        fakes["ytdlp"].error = AcquisitionFailed("network error")
        outcome = await chain.acquire_now(track("youtube"))
        assert outcome is not None and outcome.status == "retrying"
        assert calls == ["ytdlp"]  # no other upload, no Beatport: the video is retried
    finally:
        await chain.stop()
