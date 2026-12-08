from __future__ import annotations

import random
import time

import pytest

from hub.providers.youtube.titles import (
    ParsedTitle,
    parse_song_title,
    parse_video_title,
    split_artists,
)

# (title, channel, expected artists, expected title, expected mix)
VIDEO_CASES: list[tuple[str, str | None, list[str], str, str | None]] = [
    # --- recorded from real yt-dlp searches (tests/fixtures/youtube) ---
    (
        "Daft Punk - One More Time (Official Video)",
        "Daft Punk",
        ["Daft Punk"],
        "One More Time",
        None,
    ),
    (
        "Daft Punk - One More Time (Official Audio)",
        "Daft Punk",
        ["Daft Punk"],
        "One More Time",
        None,
    ),
    ("One More Time", "Daft Punk", ["Daft Punk"], "One More Time", None),
    (
        "Daft Punk - One More Time (Lyrics)",
        "PitchPerfect Channel",
        ["Daft Punk"],
        "One More Time",
        None,
    ),
    ("One More Time (12 Mix)", "Daft Punk", ["Daft Punk"], "One More Time", "12 Mix"),
    (
        "Camelphat & Elderbrook ‘Cola’",
        "Defected Records",
        ["Camelphat", "Elderbrook"],
        "Cola",
        None,
    ),
    (
        "CamelPhat & Elderbrook 'Cola' (Official Video)",
        "Defected Records",
        ["CamelPhat", "Elderbrook"],
        "Cola",
        None,
    ),
    (
        "CAMELPHAT Tuesdays At Pacha : Opening Party 2024",
        "CamelPhat",
        ["CamelPhat"],
        "CAMELPHAT Tuesdays At Pacha : Opening Party 2024",
        None,
    ),
    (
        "CamelPhat & Elderbrook - Cola (Lyric Video)",
        "Groove Bassment",
        ["CamelPhat", "Elderbrook"],
        "Cola",
        None,
    ),
    # --- dashes ---
    ("Artist – Title (Extended Mix)", None, ["Artist"], "Title", "Extended Mix"),
    ("Artist — Title", None, ["Artist"], "Title", None),
    ("Artist–Title", None, ["Artist"], "Title", None),
    ("Artist -- Title", None, ["Artist"], "Title", None),
    ("Artist- Title", None, ["Artist"], "Title", None),
    ("Jay-Z - Run This Town", None, ["Jay-Z"], "Run This Town", None),
    ("Artist - Title - Extended Mix", None, ["Artist"], "Title", "Extended Mix"),
    ("Artist - Title - Part 2", None, ["Artist"], "Title - Part 2", None),
    # --- mixes ---
    ("Fisher - Losing It (Original Mix)", None, ["Fisher"], "Losing It", "Original Mix"),
    ("Disclosure - Latch (Someone Remix)", None, ["Disclosure"], "Latch", "Someone Remix"),
    (
        "Calvin Harris - Feel So Close (Nero Remix) [Official Audio]",
        None,
        ["Calvin Harris"],
        "Feel So Close",
        "Nero Remix",
    ),
    ("Avicii - Levels (Skrillex Remix) [HD]", None, ["Avicii"], "Levels", "Skrillex Remix"),
    ("Artist - Title (VIP)", None, ["Artist"], "Title", "VIP"),
    ("Artist - Title (Dub)", None, ["Artist"], "Title", "Dub"),
    ("Artist - Title (Someone Rework)", None, ["Artist"], "Title", "Someone Rework"),
    (
        "Artist - Title (Someone Bootleg) [Free Download]",
        None,
        ["Artist"],
        "Title",
        "Someone Bootleg",
    ),
    ("Artist - Title (Someone Flip)", None, ["Artist"], "Title", "Someone Flip"),
    ("Artist - Title (Acoustic Version)", None, ["Artist"], "Title", "Acoustic Version"),
    ("Artist - Title (Someone Re-Edit)", None, ["Artist"], "Title", "Someone Re-Edit"),
    ("Artist - Title [Extended Mix]", None, ["Artist"], "Title", "Extended Mix"),
    ("Artist - Title (Radio Edit)", None, ["Artist"], "Title", "Radio Edit"),
    ("Artist - Title Extended Mix", None, ["Artist"], "Title", "Extended Mix"),
    ("Artist - Title (Instrumental)", None, ["Artist"], "Title", "Instrumental"),
    ("Artist - Title (Someone (UK) Remix)", None, ["Artist"], "Title", "Someone (UK) Remix"),
    (
        "Artist - Title (Someone Remix) (Extended Mix)",
        None,
        ["Artist"],
        "Title",
        "Someone Remix / Extended Mix",
    ),
    # Titles cut off at YouTube's length limit leave an unclosed bracket.
    ("Artist - Title (Someone Remix", None, ["Artist"], "Title", "Someone Remix"),
    ("Artist - Title (Official Video", None, ["Artist"], "Title", None),
    ("Artist - Title (Extended Mi", None, ["Artist"], "Title (Extended Mi", None),
    # --- noise ---
    ("Martin Garrix - Animals (Official Video) [4K]", None, ["Martin Garrix"], "Animals", None),
    (
        "Tiësto - The Business (Official Music Video) HD",
        "Tiësto",
        ["Tiësto"],
        "The Business",
        None,
    ),
    ("Alan Walker - Faded (Lyrics)", None, ["Alan Walker"], "Faded", None),
    ("Artist - Title (Video Clip)", None, ["Artist"], "Title", None),
    ("Artist - Title (Visualizer)", None, ["Artist"], "Title", None),
    ("Artist - Title (Audio)", None, ["Artist"], "Title", None),
    ("Artist - Title [HQ]", None, ["Artist"], "Title", None),
    ("Artist - Title (Official HD Video)", None, ["Artist"], "Title", None),
    ("Artist - Title (Official 4K Video)", None, ["Artist"], "Title", None),
    ("Artist - Title (Clip Officiel)", None, ["Artist"], "Title", None),
    ("Artist - Title (Video Oficial)", None, ["Artist"], "Title", None),
    ("Artist - Title (Official Video) (2019)", None, ["Artist"], "Title", None),
    ("Artist - Title (Explicit)", None, ["Artist"], "Title", None),
    ("Artist - Title (With Lyrics)", None, ["Artist"], "Title", None),
    ("Artist - Title (Lyrics / Lyric Video)", None, ["Artist"], "Title", None),
    ("Artist - Title [M/V]", None, ["Artist"], "Title", None),
    ("ARTIST - TITLE (OFFICIAL VIDEO)", None, ["ARTIST"], "TITLE", None),
    ("Artist - Title [OUT NOW]", None, ["Artist"], "Title", None),
    ("Artist - Title 【Official Video】", None, ["Artist"], "Title", None),
    ("【MV】Artist - Title", None, ["Artist"], "Title", None),
    ("Artist - Title | Official Video", None, ["Artist"], "Title", None),
    ("Artist - Title (Official Video) | Free Download", None, ["Artist"], "Title", None),
    ("Artist - Title // Spinnin' Records", None, ["Artist"], "Title", None),
    ("Artist - Title #shorts #edm", None, ["Artist"], "Title", None),
    ("🔥 Artist - Title 🔥", None, ["Artist"], "Title", None),
    ("PREMIERE: Artist - Title [Label Name Records]", None, ["Artist"], "Title", None),
    ("Artist - Title (Prod. by Someone)", None, ["Artist"], "Title", None),
    ("Alan Walker - Faded Official Video", None, ["Alan Walker"], "Faded", None),
    # --- obviously-noise label and genre tags ---
    (
        "Pegboard Nerds - Hero (feat. Elizaveta) [Monstercat Release]",
        "Monstercat Uncaged",
        ["Pegboard Nerds", "Elizaveta"],
        "Hero",
        None,
    ),
    (
        "[Electro] - Pegboard Nerds - Disconnected [Monstercat Release]",
        "Monstercat",
        ["Pegboard Nerds"],
        "Disconnected",
        None,
    ),
    ("Artist - Title [NCS Release]", "NoCopyrightSounds", ["Artist"], "Title", None),
    ("Artist - Title [Drumcode]", None, ["Artist"], "Title", None),
    ("Artist - Title [Melodic Techno]", None, ["Artist"], "Title", None),
    ("Artist - Title [Drum & Bass]", None, ["Artist"], "Title", None),
    ("Artist - Title [Armada Music]", None, ["Artist"], "Title", None),
    ("Artist – Title (Extended Mix) [Spinnin' Records]", None, ["Artist"], "Title", "Extended Mix"),
    # ... but unknown brackets stay in the title
    ("Artist - Title (Part 2)", None, ["Artist"], "Title (Part 2)", None),
    (
        "Artist - Title (Live at Tomorrowland 2019)",
        None,
        ["Artist"],
        "Title (Live at Tomorrowland 2019)",
        None,
    ),
    (
        "Fred again.. - Marea (We've Lost Dancing) (Official Visualiser)",
        "Fred again..",
        ["Fred again.."],
        "Marea (We've Lost Dancing)",
        None,
    ),
    # --- featuring ---
    (
        "Chase & Status - Blind Faith ft. Liam Bailey (Official Video)",
        "Chase & Status",
        ["Chase & Status", "Liam Bailey"],
        "Blind Faith",
        None,
    ),
    (
        "Above & Beyond feat. Richard Bedford - Sun & Moon (Official Music Video)",
        "Above & Beyond",
        ["Above & Beyond", "Richard Bedford"],
        "Sun & Moon",
        None,
    ),
    (
        "Lil Nas X - Old Town Road (feat. Billy Ray Cyrus) [Remix]",
        None,
        ["Lil Nas X", "Billy Ray Cyrus"],
        "Old Town Road",
        "Remix",
    ),
    ("Artist featuring Someone - Title", None, ["Artist", "Someone"], "Title", None),
    ("Artist - Title ft Someone", None, ["Artist", "Someone"], "Title", None),
    (
        "Artist - Title (feat. A & B) (Extended Mix)",
        None,
        ["Artist", "A", "B"],
        "Title",
        "Extended Mix",
    ),
    ("Artist - Title (Official Video) ft. Someone", None, ["Artist", "Someone"], "Title", None),
    ("Artist - Title (with Someone)", None, ["Artist", "Someone"], "Title", None),
    ("Artist - Stay (With You)", None, ["Artist"], "Stay (With You)", None),
    # --- artist separators ---
    (
        "Calvin Harris, Dua Lipa - One Kiss (Official Video)",
        None,
        ["Calvin Harris", "Dua Lipa"],
        "One Kiss",
        None,
    ),
    ("Skrillex x Diplo - Where Are Ü Now", None, ["Skrillex", "Diplo"], "Where Are Ü Now", None),
    (
        "Lil Nas X x Jack Harlow - Industry Baby",
        None,
        ["Lil Nas X", "Jack Harlow"],
        "Industry Baby",
        None,
    ),
    ("MALAA X JAUZ - Bloodline", None, ["MALAA", "JAUZ"], "Bloodline", None),
    ("Foxes x Wax - Title", None, ["Foxes", "Wax"], "Title", None),
    ("Boxer - Title", None, ["Boxer"], "Title", None),
    (
        "Armin van Buuren vs Vini Vici - Great Spirit (Extended Mix)",
        None,
        ["Armin van Buuren", "Vini Vici"],
        "Great Spirit",
        "Extended Mix",
    ),
    (
        "Swedish House Mafia & The Weeknd - Moth To A Flame (Official Lyric Video)",
        None,
        ["Swedish House Mafia", "The Weeknd"],
        "Moth To A Flame",
        None,
    ),
    (
        "Earth, Wind & Fire - September (Official Video)",
        None,
        ["Earth, Wind & Fire"],
        "September",
        None,
    ),
    ("Tyler, The Creator - EARFQUAKE", None, ["Tyler, The Creator"], "EARFQUAKE", None),
    ("Kool & the Gang - Celebration", None, ["Kool & the Gang"], "Celebration", None),
    ("Camo & Krooked - Ember", "UKF Drum & Bass", ["Camo & Krooked"], "Ember", None),
    ("Sasha & Digweed - Title", "Sasha & Digweed", ["Sasha & Digweed"], "Title", None),
    # --- quoted titles ---
    ('Daft Punk "One More Time"', "Daft Punk", ["Daft Punk"], "One More Time", None),
    ('Daft Punk - "One More Time"', None, ["Daft Punk"], "One More Time", None),
    ("Artist “Title” (Official Video)", None, ["Artist"], "Title", None),
    ("Artist 'Title' feat. Someone", None, ["Artist", "Someone"], "Title", None),
    (
        "Guns N' Roses - Sweet Child O' Mine (Official Music Video)",
        None,
        ["Guns N' Roses"],
        "Sweet Child O' Mine",
        None,
    ),
    ("Guns N' Roses 'Paradise City'", None, ["Guns N' Roses"], "Paradise City", None),
    ("Rock 'n' Roll Train", "AC/DC", ["AC/DC"], "Rock 'n' Roll Train", None),
    # --- Topic channels ---
    ("Strobe", "deadmau5 - Topic", ["deadmau5"], "Strobe", None),
    ("Strobe (Radio Edit)", "deadmau5 - Topic", ["deadmau5"], "Strobe", "Radio Edit"),
    ("Strobe - Radio Edit", "deadmau5 - Topic", ["deadmau5"], "Strobe", "Radio Edit"),
    (
        "Above & Beyond - Sun & Moon",
        "Above & Beyond - Topic",
        ["Above & Beyond"],
        "Sun & Moon",
        None,
    ),
    ("Title (feat. Someone)", "Artist - Topic", ["Artist", "Someone"], "Title", None),
    # --- channel heuristics and fallbacks ---
    ("Title - Artist", "Artist", ["Artist"], "Title", None),
    ("Title - Artist", "ArtistVEVO", ["Artist"], "Title", None),
    (
        "Lofi beats to relax/study to",
        "Lofi Girl",
        ["Lofi Girl"],
        "Lofi beats to relax/study to",
        None,
    ),
    ("Some Title", None, [], "Some Title", None),
    ("Official Video", "Someone", ["Someone"], "Official Video", None),
    ("Artist-Title", None, [], "Artist-Title", None),
    # --- seen in live yt-dlp searches for DJ queries (uploader names anonymised) ---
    (
        "Swedish House Mafia - Don't You Worry Child feat. John Martin "
        "(Pete Tong Radio 1 Exclusive 10.08.12)",
        "Swedish House Mafia",
        ["Swedish House Mafia", "John Martin"],
        "Don't You Worry Child (Pete Tong Radio 1 Exclusive 10.08.12)",
        None,
    ),
    ("[It Goes Like] Nanana", "Peggy Gou", ["Peggy Gou"], "[It Goes Like] Nanana", None),
    (
        "Peggy Gou - (It Goes Like) Nanana - Official Video",
        "Peggy Gou",
        ["Peggy Gou"],
        "(It Goes Like) Nanana",
        None,
    ),
    (
        "Peggy Gou '[It Goes Like] Nanana (Edit)' Official Audio",
        "Some Uploader",
        ["Peggy Gou"],
        "[It Goes Like] Nanana",
        "Edit",
    ),
    (
        "📹 Dj Mau P - Drugs from Amsterdam (5HOURS Afro House Remix) →📥 @someone_123 ",
        "Some Uploader",
        ["Dj Mau P"],
        "Drugs from Amsterdam",
        "5HOURS Afro House Remix",
    ),
    (
        "Fisher - Losing It (Orchestral)｜Tomorrowland 2019 Symphony of Unity",
        "Some Uploader",
        ["Fisher"],
        "Losing It (Orchestral) | Tomorrowland 2019 Symphony of Unity",
        None,
    ),
    (
        "Solomun – Live at Alexandra Palace, London (2026) (Official Film)",
        "Solomun (Official)",
        ["Solomun"],
        "Live at Alexandra Palace, London",
        None,
    ),
    (
        "Fred Again.. feat. The Blessed Madonna - Marea (We've Lost Dancing) [Fan Footage]",
        "Fred again . .",
        ["Fred Again..", "The Blessed Madonna"],
        "Marea (We've Lost Dancing)",
        None,
    ),
    (
        "Adam Port, Stryv - Move feat. Malachiii (Extended Version)",
        "keinemusik",
        ["Adam Port", "Stryv", "Malachiii"],
        "Move",
        "Extended Version",
    ),
    (
        "Adam Port & Stryv feat Keinemusik & Malachiii & Orso  - Move",
        "Some Uploader",
        ["Adam Port", "Stryv", "Keinemusik", "Malachiii", "Orso"],
        "Move",
        None,
    ),
    (
        "Hugel - Morenita - feat. Cumbiafrica",
        "Cr2 Records",
        ["Hugel", "Cumbiafrica"],
        "Morenita",
        None,
    ),
    (
        "Anyma & Chris Avantgarde - Eternity (Massano Remix) [Live from Afterlife Chile]",
        "Anyma",
        ["Anyma", "Chris Avantgarde"],
        "Eternity [Live from Afterlife Chile]",
        "Massano Remix",
    ),
    (
        "Mau P - Drugs From Amsterdam (Unlocked & Spiady Edit) (Uptempo)",
        None,
        ["Mau P"],
        "Drugs From Amsterdam (Uptempo)",
        "Unlocked & Spiady Edit",
    ),
    (
        "John Summit & Hayla - Where You Are (GRiZ Remix) [Official Lyric Visualizer]",
        "John Summit",
        ["John Summit", "Hayla"],
        "Where You Are",
        "GRiZ Remix",
    ),
    (
        "Age Of Love - The Age Of Love (Charlotte de Witte & Enrico Sangiuliano Remix)",
        "Charlotte de Witte",
        ["Age Of Love"],
        "The Age Of Love",
        "Charlotte de Witte & Enrico Sangiuliano Remix",
    ),
    (
        "Skrillex, Fred again.. & Flowdan - Rumble [Official Music Video]",
        "Skrillex",
        ["Skrillex", "Fred again..", "Flowdan"],
        "Rumble",
        None,
    ),
    # --- DJ sets: the full name stays the title, the performer becomes the artist ---
    ("Solomun @ Boiler Room [2015]", "Some Uploader", ["Solomun"], "Solomun @ Boiler Room", None),
    ("Solomun live @Boiler Room", "Some Uploader", ["Solomun"], "Solomun live @Boiler Room", None),
    (
        "Fisher  - Losing It (OFFICIAL MUSIC VIDEO) @SOMEONE",
        "Some Uploader",
        ["Fisher"],
        "Losing It",
        None,
    ),
    (
        "Dom Dolla b2b Solomun Live @ The Wool Store Melbourne, 2024",
        "Dom Dolla",
        ["Dom Dolla", "Solomun"],
        "Dom Dolla b2b Solomun Live @ The Wool Store Melbourne, 2024",
        None,
    ),
    (
        "Charlotte de Witte | Tomorrowland Winter 2026",
        "Tomorrowland",
        ["Charlotte de Witte"],
        "Charlotte de Witte | Tomorrowland Winter 2026",
        None,
    ),
    (
        "Solomun | Boiler Room: Tulum",
        "Boiler Room",
        ["Solomun"],
        "Solomun | Boiler Room: Tulum",
        None,
    ),
    # ... but a pipe alone does not name a performer when the channel is not the event
    (
        "Charlotte de Witte at Tomorrowland Belgium 2025 (Main Stage Closing)",
        "Charlotte de Witte",
        ["Charlotte de Witte"],
        "Charlotte de Witte at Tomorrowland Belgium 2025 (Main Stage Closing)",
        None,
    ),
    ("Chill Vibes | Lofi Mix", "Some Uploader", ["Some Uploader"], "Chill Vibes | Lofi Mix", None),
]


@pytest.mark.parametrize(
    ("raw", "channel", "artists", "title", "mix"),
    VIDEO_CASES,
    ids=[f"{i:03d}:{case[0][:40]}" for i, case in enumerate(VIDEO_CASES)],
)
def test_parse_video_title(
    raw: str, channel: str | None, artists: list[str], title: str, mix: str | None
) -> None:
    assert parse_video_title(raw, channel) == ParsedTitle(artists, title, mix)


def test_case_count() -> None:
    # The brief asks for a broad table; keep it from silently shrinking.
    assert len(VIDEO_CASES) >= 40


# (song title from YouTube Music, featured artists, title, mix)
SONG_CASES: list[tuple[str, list[str], str, str | None]] = [
    ("One More Time (Radio Edit)", [], "One More Time", "Radio Edit"),
    ("One More Time", [], "One More Time", None),
    ("One More Time (feat. Alida)", ["Alida"], "One More Time", None),
    ("Cola (Club Mix)", [], "Cola", "Club Mix"),
    ("Cola (Dark Matter Edit)", [], "Cola", "Dark Matter Edit"),
    ("Cola (ARTBAT Extended Remix)", [], "Cola", "ARTBAT Extended Remix"),
    ("Blackbirds (feat. Leo Stannard)", ["Leo Stannard"], "Blackbirds", None),
    ("Strobe - Radio Edit", [], "Strobe", "Radio Edit"),
    # A song dash is a version marker, never an artist separator.
    ("Bohemian Rhapsody - Remastered 2011", [], "Bohemian Rhapsody - Remastered 2011", None),
    ("Bohemian Rhapsody (Remastered 2011)", [], "Bohemian Rhapsody (Remastered 2011)", None),
    ("Titanium feat. Sia", ["Sia"], "Titanium", None),
    ("Levels - Skrillex Remix", [], "Levels", "Skrillex Remix"),
    ("Song (Official Audio)", [], "Song", None),
    ("", [], "", None),
]


@pytest.mark.parametrize(("raw", "featured", "title", "mix"), SONG_CASES)
def test_parse_song_title(raw: str, featured: list[str], title: str, mix: str | None) -> None:
    assert parse_song_title(raw) == ParsedTitle(featured, title, mix)


@pytest.mark.parametrize(
    ("text", "keep_whole", "expected"),
    [
        ("A & B", (), ["A", "B"]),
        ("A, B & C", (), ["A", "B", "C"]),
        ("A x B", (), ["A", "B"]),
        ("A × B", (), ["A", "B"]),
        ("A vs. B", (), ["A", "B"]),
        ("A VS B", (), ["A", "B"]),
        ("A / B", (), ["A", "B"]),
        ("AC/DC", (), ["AC/DC"]),
        ("W&W", (), ["W&W"]),
        ("Lil Nas X", (), ["Lil Nas X"]),
        ("Lil Nas X & Billy Ray Cyrus", (), ["Lil Nas X", "Billy Ray Cyrus"]),
        ("Above & Beyond, Seven Lions", (), ["Above & Beyond", "Seven Lions"]),
        ("Rampa, &ME & Adam Port", (), ["Rampa", "&ME", "Adam Port"]),
        ("Sasha & Digweed", ("Sasha & Digweed",), ["Sasha & Digweed"]),
        ("A & a", (), ["A"]),
        ("", (), []),
        (None, (), []),
    ],
)
def test_split_artists(text: str | None, keep_whole: tuple[str, ...], expected: list[str]) -> None:
    assert split_artists(text, keep_whole=keep_whole) == expected


def test_empty_title_keeps_channel_artist() -> None:
    assert parse_video_title("", "Someone - Topic") == ParsedTitle(["Someone"], "", None)
    assert parse_video_title("   ", None) == ParsedTitle([], "", None)


def test_output_is_clean_utf8() -> None:
    parsed = parse_video_title("Artist\x00 - Ti\ud800tle (Official Video)", "Chan\x07nel")
    for value in [*parsed.artists, parsed.title]:
        value.encode("utf-8")  # raises on lone surrogates
        assert "\x00" not in value and "\x07" not in value


def _private_use(text: str) -> bool:
    return any(0xE000 <= ord(c) <= 0xF8FF for c in text)


def test_private_use_characters_in_titles_are_dropped() -> None:
    # Icon-font glyphs (private use) must not collide with the parser's placeholders.
    parsed = parse_video_title("Song 5 - Title ", "Channel")
    assert parsed == ParsedTitle(["Song 5"], "Title", None)
    assert split_artists("A 9 & B") == ["A 9", "B"]


_FUZZ_PIECES = [
    "Artist",
    "Title",
    " - ",
    " – ",
    "—",
    "-",
    " ",
    "(",
    ")",
    "[",
    "]",
    "【",
    "】",
    "feat.",
    " ft ",
    " x ",
    " X ",
    " & ",
    ",",
    "'",
    '"',
    "“",
    "”",
    "‘",
    "’",
    "Official Video",
    "Remix",
    "Extended Mix",
    "|",
    " | ",
    "｜",
    " @ ",
    "@",
    " #tag",
    "",
    "1",
    "0",
    "0",
    "2019",
    "🔥",
    "\x00",
    "\ud800",
    "Topic",
    "VEVO",
    "(feat. X",
    "Mix)",
    "Lil Nas X",
    "Above & Beyond",
    "b2b",
    "Live",
]


def test_parser_survives_random_titles() -> None:
    rng = random.Random(20261024)
    channels = [None, "", "Chan", "Artist - Topic", "", "ArtistVEVO", "Title"]
    for _ in range(3000):
        raw = "".join(rng.choice(_FUZZ_PIECES) for _ in range(rng.randint(0, 14)))
        channel = rng.choice(channels)
        for parsed in (parse_video_title(raw, channel), parse_song_title(raw)):
            values = [parsed.title, *parsed.artists, parsed.mix or ""]
            for value in values:
                value.encode("utf-8")  # valid UTF-8: no lone surrogates
                assert not _private_use(value), (raw, channel, parsed)
                assert "\x00" not in value
            assert all(a.strip() for a in parsed.artists), (raw, parsed)
            assert parsed.mix is None or parsed.mix.strip(), (raw, parsed)


_PATHOLOGICAL = {
    "open-parens": "(" * 5000,
    "open-squares": "[" * 5000,
    "dashes": " - " * 2000,
    "long-unclosed": "a" * 20000 + " (",
    "feats": "feat. " * 2000,
    "nested-unclosed": "(a(b(c(d" * 1000,
    "xs": "x " * 5000,
    "hashtags": "#a " * 3000,
    "noise-groups": "Artist - Title " + "(Official Video) " * 500,
}


@pytest.mark.parametrize("raw", list(_PATHOLOGICAL.values()), ids=list(_PATHOLOGICAL))
def test_pathological_titles_stay_fast(raw: str) -> None:
    # Guards against catastrophic regex backtracking: a title is never worth a stall.
    start = time.perf_counter()
    parse_video_title(raw, "Channel")
    parse_song_title(raw)
    assert time.perf_counter() - start < 2.0
