"""Turn free-text YouTube titles into artists, title and mix.

Plain video titles carry everything in one string: ``"Artist - Title (Extended Mix)"``,
decorated with noise such as ``(Official Video)``, ``[Monstercat Release]`` or hashtags.
Later matching (phase 2) needs separate artist, title and mix fields, so this module
splits them conservatively: anything it does not recognise stays in the title rather than
being guessed away.

Two entry points:

- ``parse_video_title(title, channel)`` for yt-dlp videos: splits ``Artist - Title``,
  ``Artist "Title"`` and ``Artist 'Title'``, applies the ``"ARTIST - Topic"`` channel rule,
  names the performer of DJ sets (``Artist @ Venue``, ``Artist | Event`` on the event's
  channel) and falls back to the channel as the artist when the title has no structure.
- ``parse_song_title(title)`` for YouTube Music songs, whose artists arrive structured: it
  only pulls the mix, featured artists and noise out of the title, because song titles
  such as ``"Strobe - Radio Edit"`` use a dash for the version, not for the artist.

Both are pure functions over strings.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Literal

from hub.core.text import normalize_for_match, sanitize

__all__ = ["ParsedTitle", "parse_song_title", "parse_video_title", "split_artists"]


@dataclass(frozen=True, slots=True)
class ParsedTitle:
    artists: list[str] = field(default_factory=list)
    title: str = ""
    mix: str | None = None


# --------------------------------------------------------------------------------------
# Vocabulary
# --------------------------------------------------------------------------------------

# A bracket group made only of these words is decoration: "(Official Music Video)",
# "[HD]", "(Lyrics / Lyric Video)", "[Free Download]", "(Clip Officiel)".
_NOISE_WORDS = frozenset(
    """
    official officiel officielle oficial ufficiale offizielles offizielle
    video videos vídeo videoclip videoclipe clip clipe music musikvideo mv
    audio lyric lyrics letra paroles visualizer visualiser visualization visualisation
    hd hq uhd 4k 8k 1080p 720p 60fps full only vertical song film footage fan made
    free download dl out now premiere exclusive new explicit with
    no copyright royalty nocopyrightsounds ncs
    """.split()
)

# Square-bracket tags made only of genre words are channel decoration: "[Techno]",
# "[Drum & Bass]", "[Melodic House]" (Trap Nation / Monstercat style).
_GENRE_WORDS = frozenset(
    """
    house techno trance dubstep trap dnb drum bass and future electro electronic edm
    hardstyle hardcore hard tech deep progressive melodic minimal garage uk ukg jungle
    breakbeat breaks psytrance psy chill chillout chillstep lofi lo-fi glitch hip hop
    moombahton riddim big room nu disco indie dance afro organic tropical funky funk
    soulful jackin bassline speed liquid neurofunk halftime midtempo synthwave
    electropop pop rock ambient downtempo idm phonk hardtech acid industrial uplifting
    vocal club slap g-house 140 2-step
    """.split()
)

# Labels and channels that tag uploads with their own name, compared to the whole bracket
# content ("[Drumcode]", "(Anjunadeep)").
_KNOWN_LABELS = frozenset(
    """
    monstercat|ncs|nocopyrightsounds|spinnin'|spinnin|spinnin' deep|armada|anjunabeats|
    anjunadeep|anjunachill|drumcode|defected|toolroom|hospital|ram|ukf|proximity|
    trap nation|chill nation|bass nation|mrsuicidesheep|selected|tomorrowland|ultra|stmpd|
    stmpd rcrds|revealed|musical freedom|protocol|hexagon|mau5trap|owsla|ninja tune|warp|
    dim mak|mad decent|afterlife|diynamic|kompakt|innervisions|ministry of sound|cr2|
    axtone|size|enhanced|ophelia|bitbird|never say die|disciple|critical|viper|
    shogun audio|metalheadz|liquicity|hospitality|keinemusik|solid grooves|hot creations|
    dirtybird|sola|crosstown rebels|cercle|boiler room|future house music|
    the vibe guide|majestic casual|electronic gems|clubbing tv|house nation
    """.replace("\n", "").split("|")
)

_LABEL_WORD_RE = re.compile(
    r"\b(?:records|recordings|release|releases|label|monstercat|nocopyrightsounds|ncs)\b"
)
_MUSIC_WORD_RE = re.compile(r"\bmusic\b")

# A bracket group or trailing segment whose content ends in one of these names a version.
_MIX_END_RE = re.compile(
    r"(?:^|(?<=[\s\-'\"(\[]))(?:mix|edit|remix|rmx|vip|dub|rework|re-?work|bootleg|flip|"
    r"version|refix|remake|mashup|mash-?up|re-?edit|instrumental|acapella|a\s?cappella|"
    r"extended|acoustic|sped\s+up|slowed|reverb|nightcore)\.?$",
    re.IGNORECASE,
)

# Unbracketed version phrases that are safe to split off the end of a title.
_FIXED_MIX_RE = re.compile(
    r"\s+(?P<mix>(?:extended|original|radio|club|vip|dub)\s+(?:mix|edit|version|remix))\s*$",
    re.IGNORECASE,
)

_FEAT_INNER_RE = re.compile(r"^(?:feat\.?|ft\.?|featuring|with|w/)\s+(?P<who>.+)$", re.IGNORECASE)
_FEAT_TAIL_RE = re.compile(r"\s(?:feat\.?|ft\.?|featuring)\s+(?P<who>.+)$", re.IGNORECASE)
# "(with Someone)" credits an artist, "(With You)" is part of the song name.
_NOT_FEATURED = frozenset({"me", "you", "u", "us", "him", "her", "them", "it", "love", "lyrics"})
_PROD_RE = re.compile(r"^prod(?:\.|uced)?\b", re.IGNORECASE)
_YEAR_RE = re.compile(r"(?:19|20)\d\d")

# Decoration outside brackets: trailing hashtags and @handles ("... #edm @someone").
_TRAILING_TAGS_RE = re.compile(r"(?:\s+[#@][^\s#@]+)+\s*$")
_LEADING_NOISE_RE = re.compile(
    r"^(?:(?:(?:world\s+)?premiere|exclusive|out\s+now!*|free\s+(?:download|dl))\s*[:|\-–—]+"
    r"|new\s*[:!]+)\s*",
    re.IGNORECASE,
)
_TRAILING_NOISE_RE = re.compile(
    r"\s+(?:official\s+(?:music\s+|lyric\s+|hd\s+|4k\s+)?(?:video|audio|visuali[sz]er)|"
    r"music\s+video|lyric\s+video|lyrics?|visuali[sz]er|hd|hq|4k|1080p|720p|"
    r"free\s+download|out\s+now)\s*[!.]*$",
    re.IGNORECASE,
)

# Bracket groups: round (one level of nesting allowed, for "(Someone (UK) Remix)"),
# square and CJK lenticular brackets.
_BRACKET_RE = re.compile(
    r"\((?P<round>(?:[^()]|\([^()]*\))*)\)"
    r"|\[(?P<square>(?:[^\[\]]|\[[^\[\]]*\])*)\]"
    r"|【(?P<cjk>[^【】]*)】"
)
_UNCLOSED_RE = re.compile(r"\s\((?P<round>[^()]+)$")
_LEADING_BRACKET_RE = re.compile(r"^\s*(?:\[(?P<square>[^\[\]]*)\]|【(?P<cjk>[^【】]*)】)\s*")
_LEADING_SEP_RE = re.compile(r"^[\s\-–—|:~]+")
_TRAILING_SEP_RE = re.compile(r"[\s\-–—|:~,]+$")

# "Artist - Title". Hyphens need spaces on both sides so "Jay-Z" and "Re-Edit" survive;
# en and em dashes are never used inside names, so they separate even without spaces.
_SEP_RE = re.compile(r"\s*[–—―]\s*|\s+(?:--?|~)\s+")
_LOOSE_SEP_RE = re.compile(r"(?<=\S)-\s+|\s+-(?=\S)")  # "Artist- Title", "Artist -Title"
_PIPE_RE = re.compile(r"\s+(?:[|｜]|//)\s+")
# DJ sets: "Artist @ Venue", "Artist b2b Artist Live @ Venue".
_AT_RE = re.compile(r"\s+@\s*(?=\S)")  # also "Artist live @Venue"; never "a@b.com"
_SET_SUFFIX_RE = re.compile(r"\s+(?:live(?:\s+set)?|dj\s+set|set)$", re.IGNORECASE)

# Hyphens stay inside tokens ("lo-fi", "g-house"); a lone dash is dropped in _tokens().
_TOKEN_SPLIT_RE = re.compile(r"[\s/|&+,:;!?.*~()\[\]–—]+")

_QUOTE_PAIRS = {
    '"': '"',
    "“": "”",
    "„": "“",
    "‘": "’",
    "«": "»",
    "'": "'",
    "「": "」",
    "『": "』",
}

# Placeholders protect kept bracket groups and known artist names from the splitters.
# Private-use characters never occur in real titles.
_KEEP_OPEN, _KEEP_CLOSE = "\ue000", "\ue001"
_KEEP_RE = re.compile(f"{_KEEP_OPEN}(\\d+){_KEEP_CLOSE}")
# Titles can carry private-use characters themselves (icon fonts); they must never be
# mistaken for the placeholders, so inputs lose them first.
_PRIVATE_USE_RE = re.compile(r"[\ue000-\uf8ff]")

_TOPIC_RE = re.compile(r"^(?P<artist>.*\S)\s+-\s+Topic$", re.IGNORECASE)
_VEVO_RE = re.compile(r"(?<=\S)\s*VEVO$")

# --------------------------------------------------------------------------------------
# Artist lists
# --------------------------------------------------------------------------------------

# Acts whose names contain a separator ("&", ",", " x "). Splitting them would turn
# "Above & Beyond" into two artists that do not exist.
_KNOWN_GROUPS = (
    "Above & Beyond",
    "Chase & Status",
    "Camo & Krooked",
    "Gabriel & Dresden",
    "Dimitri Vegas & Like Mike",
    "Prok & Fitch",
    "Kraak & Smaak",
    "Tube & Berger",
    "Mr. Belt & Wezol",
    "Simon & Garfunkel",
    "Hall & Oates",
    "Kool & the Gang",
    "Earth, Wind & Fire",
    "Crosby, Stills, Nash & Young",
    "Emerson, Lake & Palmer",
    "Tyler, The Creator",
    "Mumford & Sons",
    "Nick Cave & the Bad Seeds",
    "Sly & the Family Stone",
    "Bob Marley & the Wailers",
    "Marina & the Diamonds",
    "Florence & the Machine",
    "Echo & the Bunnymen",
    "Belle & Sebastian",
    "Angus & Julia Stone",
    "Iron & Wine",
    "Years & Years",
    "Matt & Kim",
    "Smith & Thell",
    "Lilly Wood & the Prick",
)
_KNOWN_GROUPS_RE = re.compile(
    "|".join(
        rf"(?<!\w){re.escape(name)}(?!\w)" for name in sorted(_KNOWN_GROUPS, key=len, reverse=True)
    ),
    re.IGNORECASE,
)
_GROUP_OPEN, _GROUP_CLOSE = "\ue002", "\ue003"
_GROUP_RE = re.compile(f"{_GROUP_OPEN}(\\d+){_GROUP_CLOSE}")

# No IGNORECASE here: case decides whether an "X" separates names. "vs" and the DJ
# set credit "b2b" (back to back) separate in any case.
_VS = r"\s+(?:[vV][sS]\.?|[bB]2[bB]|[bB]3[bB])\s+"
_ARTIST_SEP_LOWER_X = re.compile(rf"\s*[,;]\s*|\s+&\s+|\s+[x×]\s+|{_VS}|\s+/\s+")
# An uppercase " X " also separates ("SKRILLEX X DIPLO", "Skrillex X Diplo"), but only
# when no lowercase " x " is present, so "Lil Nas X x Jack Harlow" keeps its X.
# The X must sit between two names: in "Lil Nas X & Someone" it ends a name.
_UPPER_X = r"(?<=[^\s&,;/])\s+[xX×]\s+(?=[^\s&,;/])"
_ARTIST_SEP_ANY_X = re.compile(rf"\s*[,;]\s*|\s+&\s+|{_UPPER_X}|{_VS}|\s+/\s+")
_ARTIST_SEP_NO_X = re.compile(rf"\s*[,;]\s*|\s+&\s+|{_VS}|\s+/\s+")
_LOWER_X_RE = re.compile(r"\s+[x×]\s+")
_UPPER_X_RE = re.compile(r"(?<=[^\s&,;/])\s+X\s+(?=[^\s&,;/])")


def split_artists(text: str | None, *, keep_whole: Iterable[str | None] = ()) -> list[str]:
    """Split an artist credit on ``,``, ``&``, `` x ``, ``vs`` and `` / ``.

    ``x`` only separates as a standalone word between names (never inside words like
    "Foxes"); known acts ("Above & Beyond", "Earth, Wind & Fire") and names equal to one
    of ``keep_whole`` (usually the uploading channel) are kept whole.
    """
    text = _clean_piece(_PRIVATE_USE_RE.sub("", sanitize(text)))
    if not text:
        return []
    whole = {_compact(k) for k in keep_whole if k}
    if _compact(text) in whole:
        return [text]
    protected: list[str] = []

    def protect(match: re.Match[str]) -> str:
        protected.append(match.group(0))
        return f"{_GROUP_OPEN}{len(protected) - 1}{_GROUP_CLOSE}"

    work = _KNOWN_GROUPS_RE.sub(protect, text)
    if _LOWER_X_RE.search(work):
        parts = _ARTIST_SEP_LOWER_X.split(work)
    elif _UPPER_X_RE.search(work):
        parts = _ARTIST_SEP_ANY_X.split(work)
    else:
        parts = _ARTIST_SEP_NO_X.split(work)
    out: list[str] = []
    for part in parts:
        name = _GROUP_RE.sub(lambda m: protected[int(m.group(1))], part)
        name = _clean_piece(name)
        if name:
            out.append(name)
    return _dedupe(out)


# --------------------------------------------------------------------------------------
# Public parsers
# --------------------------------------------------------------------------------------


def parse_video_title(title: str, channel: str | None = None) -> ParsedTitle:
    """Parse a plain YouTube video title.

    ``"Artist - Title (Someone Remix) [Official Video]"`` ->
    ``ParsedTitle(["Artist"], "Title", "Someone Remix")``. A channel named
    ``"ARTIST - Topic"`` is the artist. A DJ set (``"Artist @ Venue"``) keeps its whole
    name as the title with the performer as the artist. A title with no recognisable
    structure is kept as-is (minus decoration) with the channel as the artist.
    """
    return _parse(title, channel, split_artist=True)


def parse_song_title(title: str) -> ParsedTitle:
    """Parse a YouTube Music song title, whose artists come separately.

    Only the mix, featured artists and decoration are pulled out:
    ``"One More Time (Radio Edit)"`` -> ``ParsedTitle([], "One More Time", "Radio Edit")``;
    ``"Titanium (feat. Sia)"`` -> ``ParsedTitle(["Sia"], "Titanium", None)``.
    """
    return _parse(title, None, split_artist=False)


# --------------------------------------------------------------------------------------
# Implementation
# --------------------------------------------------------------------------------------

_Verdict = Literal["drop", "feat", "mix", "keep"]


def _parse(title: str, channel: str | None, *, split_artist: bool) -> ParsedTitle:
    original = sanitize(_PRIVATE_USE_RE.sub("", title or ""))
    channel = _PRIVATE_USE_RE.sub("", channel or "") or None
    topic_artist = _topic_artist(channel)
    channel_artist = topic_artist or _clean_channel(channel)
    if not original:
        return ParsedTitle([channel_artist] if channel_artist else [], "", None)

    featured: list[str] = []
    mixes: list[str] = []
    kept: list[str] = []

    text = _strip_decorations(original.replace("｜", " | "))
    text = _LEADING_NOISE_RE.sub("", text)
    text = _strip_leading_brackets(text, featured, mixes)
    text = _extract_brackets(text, featured, mixes, kept)
    text = _strip_pipe_noise(text)
    text = _strip_trailing_noise(text)
    text, fixed_mix = _strip_fixed_mix(text)

    segments = _split_segments(text)
    artist_text: str | None = None
    if topic_artist:
        # Topic uploads ("art tracks") carry only the track name; drop a leading
        # "Artist - " that repeats the channel's artist.
        if len(segments) > 1 and _compact(segments[0]) == _compact(topic_artist):
            segments = segments[1:]
    elif split_artist and len(segments) > 1:
        artist_text, segments = segments[0], segments[1:]
    segments = _pop_trailing_segments(segments, mixes)
    title_text = " - ".join(segments)
    if fixed_mix:
        mixes.append(fixed_mix)

    if split_artist and not topic_artist and artist_text is None:
        quoted = _split_quoted(title_text)
        if quoted is not None:
            artist_text, title_text = quoted
        else:
            # A DJ set keeps its full name as the title; only the performer is pulled out.
            artist_text = _set_performer(title_text, channel_artist)

    title_text, title_feat = _split_feat(title_text)
    if artist_text is not None:
        artist_text, artist_feat = _split_feat(artist_text)
        featured[:0] = artist_feat
    featured.extend(title_feat)

    channel_key = _compact(channel_artist) if channel_artist else ""
    if (
        artist_text
        and channel_key
        and _compact(_restore(title_text, kept)) == channel_key
        and _compact(_restore(artist_text, kept)) != channel_key
    ):
        # "Title - Artist" uploaded by Artist's own channel.
        artist_text, title_text = title_text, artist_text

    title_text = _clean_piece(_unquote(_restore(title_text, kept)))
    if not title_text:
        title_text = original

    if artist_text:
        artists = split_artists(_unquote(_restore(artist_text, kept)), keep_whole=[channel_artist])
    elif channel_artist and split_artist:
        artists = [channel_artist]
    else:
        artists = []
    for name in featured:
        artists.extend(split_artists(_restore(name, kept)))

    mix_parts = [_clean_piece(_unquote(_restore(m, kept))) for m in mixes]
    mix = " / ".join(_dedupe([m for m in mix_parts if m])) or None
    return ParsedTitle(_dedupe(artists), title_text, mix)


def _classify(content: str, *, square: bool) -> tuple[_Verdict, str]:
    if not content:
        return "drop", ""
    folded = content.casefold()
    if _is_noise(folded):
        return "drop", ""
    feat = _FEAT_INNER_RE.match(content)
    if feat and feat.group("who").casefold() not in _NOT_FEATURED:
        return "feat", feat.group("who")
    if _MIX_END_RE.search(content):
        return "mix", content
    if _PROD_RE.match(content) or _is_label(folded, square=square):
        return "drop", ""
    return "keep", content


def _tokens(folded: str) -> list[str]:
    folded = folded.replace("m/v", "mv").replace("d&b", "dnb")
    return [t for t in (w.strip("-") for w in _TOKEN_SPLIT_RE.split(folded)) if t]


def _is_noise(folded: str) -> bool:
    folded = folded.strip()
    if _YEAR_RE.fullmatch(folded):
        return True
    tokens = _tokens(folded)
    return bool(tokens) and all(t in _NOISE_WORDS for t in tokens)


def _is_label(folded: str, *, square: bool) -> bool:
    folded = folded.strip()
    if _LABEL_WORD_RE.search(folded) or folded in _KNOWN_LABELS:
        return True
    if not square:
        return False
    if _MUSIC_WORD_RE.search(folded):
        return True
    tokens = _tokens(folded)
    return bool(tokens) and all(t in _GENRE_WORDS or t in _NOISE_WORDS for t in tokens)


def _strip_leading_brackets(text: str, featured: list[str], mixes: list[str]) -> str:
    # "[Electro] - Artist - Title", "【MV】Artist - Title", "[Premiere] ...": a leading
    # tag goes when it is decoration or set off by a separator. Anything else may be the
    # start of the name itself, as in "[It Goes Like] Nanana".
    while True:
        match = _LEADING_BRACKET_RE.match(text)
        if match is None or match.end() >= len(text):
            return text
        rest = text[match.end() :]
        content = sanitize(match.group("square") or match.group("cjk") or "")
        verdict, value = _classify(content, square=True)
        if verdict == "keep" and rest[:1] not in ("-", "–", "—", "|", ":", "~"):
            return text
        if verdict == "feat":
            featured.append(value)
        elif verdict == "mix":
            mixes.append(value)
        text = _LEADING_SEP_RE.sub("", rest)


def _extract_brackets(text: str, featured: list[str], mixes: list[str], kept: list[str]) -> str:
    def replace(match: re.Match[str]) -> str:
        square = match.group("round") is None
        raw = match.group("round") if not square else match.group("square") or match.group("cjk")
        verdict, value = _classify(sanitize(raw), square=square)
        if verdict == "feat":
            featured.append(value)
        elif verdict == "mix":
            mixes.append(value)
        elif verdict == "keep":
            kept.append(match.group(0))
            return f" {_KEEP_OPEN}{len(kept) - 1}{_KEEP_CLOSE} "
        return " "

    text = _BRACKET_RE.sub(replace, text)
    # A title cut off by the 100-character limit: "Artist - Title (Extended Mi".
    unclosed = _UNCLOSED_RE.search(text)
    if unclosed is not None:
        verdict, value = _classify(sanitize(unclosed.group("round")), square=False)
        if verdict != "keep":
            if verdict == "feat":
                featured.append(value)
            elif verdict == "mix":
                mixes.append(value)
            text = text[: unclosed.start()]
    return _collapse(text)


def _strip_pipe_noise(text: str) -> str:
    # "Artist - Title | Official Video" or "Artist - Title // Free Download": drop the
    # decoration segments, keep anything else as part of the title.
    parts = _PIPE_RE.split(text)
    if len(parts) == 1:
        return text
    kept = [p for p in parts if p.strip() and not _is_decoration_segment(p)]
    return " | ".join(kept) if kept else text


def _is_decoration_segment(segment: str) -> bool:
    folded = segment.casefold().strip()
    return _is_noise(folded) or _is_label(folded, square=False)


def _strip_trailing_noise(text: str) -> str:
    while True:
        stripped = _TRAILING_SEP_RE.sub("", _TRAILING_NOISE_RE.sub("", text))
        if stripped == text or not stripped:
            return text
        text = stripped


def _strip_fixed_mix(text: str) -> tuple[str, str | None]:
    match = _FIXED_MIX_RE.search(text)
    if match is None or match.start() == 0:
        return text, None
    rest = _TRAILING_SEP_RE.sub("", text[: match.start()])
    if not rest:
        return text, None
    return rest, match.group("mix")


def _split_segments(text: str) -> list[str]:
    parts = [p for p in (_clean_piece(s) for s in _SEP_RE.split(text)) if p]
    if len(parts) > 1:
        return parts
    loose = [p for p in (_clean_piece(s) for s in _LOOSE_SEP_RE.split(text, maxsplit=1)) if p]
    if len(loose) > 1:
        return loose
    return [_clean_piece(text)] if _clean_piece(text) else []


def _pop_trailing_segments(segments: list[str], mixes: list[str]) -> list[str]:
    # "Artist - Title - Extended Mix" / "Title - Radio Edit" / "Artist - Title - Lyrics".
    segments = list(segments)
    tail: list[str] = []
    while len(segments) > 1:
        last = segments[-1]
        if _KEEP_RE.search(last):
            break
        folded = last.casefold()
        if _MIX_END_RE.search(last):
            tail.insert(0, last)
        elif not (_is_noise(folded) or _is_label(folded, square=False)):
            break
        segments.pop()
    mixes.extend(tail)
    return segments


def _split_quoted(text: str) -> tuple[str, str] | None:
    """``Artist "Title"`` / ``Artist ‘Title’`` -> (artist, title), else None."""
    for i, char in enumerate(text):
        close = _QUOTE_PAIRS.get(char)
        if close is None or i == 0 or not text[i - 1].isspace():
            continue
        j = text.rfind(close)
        if j <= i + 1:
            return None
        after = text[j + 1 :]
        if after and not (after[0].isspace() or after[0] in ",.!?:;"):
            return None
        artist, title, rest = text[:i].strip(), text[i + 1 : j].strip(), after.strip()
        if not artist or not title:
            return None
        if rest:
            # Accept only what the earlier passes leave behind: kept brackets ("(Part 2)")
            # and featuring credits. Anything else means the quote was an apostrophe, as
            # in "Rock 'n' Roll Train".
            leftover = _KEEP_RE.sub("", rest).strip()
            if leftover and not re.match(r"^(?:feat\.?|ft\.?|featuring)\s", leftover, re.I):
                return None
            title = f"{title} {rest}"
        return artist, title
    return None


def _split_feat(text: str) -> tuple[str, list[str]]:
    match = _FEAT_TAIL_RE.search(text)
    if match is None:
        return text, []
    head = _TRAILING_SEP_RE.sub("", text[: match.start()])
    who = match.group("who")
    # "Title feat. Someone (Pete Tong Radio 1 Exclusive)": the kept bracket after the
    # credit describes the title, not the featured artist.
    kept = _KEEP_RE.search(who)
    if kept is not None:
        head = f"{head} {who[kept.start() :]}"
        who = who[: kept.start()]
    if not head.strip() or not who.strip():
        return text, []
    return head, [who.strip()]


def _set_performer(text: str, channel: str | None) -> str | None:
    """The performer of a DJ set title without a dash, else None.

    ``"Artist @ Venue"`` and ``"Artist b2b Artist Live @ Venue"`` name the performer on
    the left. ``"Artist | Event"`` does too when the uploading channel is the event
    ("Solomun | Boiler Room: Tulum" on Boiler Room's channel).
    """
    at_parts = _AT_RE.split(text, maxsplit=1)
    if len(at_parts) == 2:
        performer = _SET_SUFFIX_RE.sub("", at_parts[0].strip())
        return performer or None
    channel_key = _compact(channel)
    pipe_parts = _PIPE_RE.split(text)
    if channel_key and len(pipe_parts) == 2:
        left, right = (_compact(_KEEP_RE.sub(" ", p)) for p in pipe_parts)
        if left and channel_key in right and channel_key not in left:
            return pipe_parts[0].strip()
    return None


def _unquote(text: str) -> str:
    text = text.strip()
    if len(text) > 2 and _QUOTE_PAIRS.get(text[0]) == text[-1]:
        return text[1:-1].strip()
    return text


def _restore(text: str, kept: list[str]) -> str:
    def original(match: re.Match[str]) -> str:
        index = int(match.group(1))
        return kept[index] if index < len(kept) else ""

    return _KEEP_RE.sub(original, text)


def _topic_artist(channel: str | None) -> str | None:
    match = _TOPIC_RE.match(sanitize(channel))
    return match.group("artist") if match else None


def _clean_channel(channel: str | None) -> str | None:
    name = _VEVO_RE.sub("", sanitize(channel))
    return name or None


_DECOR_CATS = frozenset({"So", "Sk", "Cf", "Mn", "Me"})
_DECOR_CHARS = frozenset("|•·*~=>→⇒⟶➔")


def _is_decoration(char: str) -> bool:
    return char.isspace() or char in _DECOR_CHARS or unicodedata.category(char) in _DECOR_CATS


def _strip_decorations(text: str) -> str:
    # Emoji, arrows, hashtags and @handles around a title:
    # "🔥 Artist - Title 🔥", "Artist - Title →📥 @someone #edm".
    while True:
        start, end = 0, len(text)
        while start < end and _is_decoration(text[start]):
            start += 1
        while end > start and _is_decoration(text[end - 1]):
            end -= 1
        if start >= end:
            return text
        stripped = _TRAILING_TAGS_RE.sub("", text[start:end])
        if stripped == text or not stripped.strip():
            return text
        text = stripped


def _clean_piece(text: str) -> str:
    text = _collapse(text)
    text = _LEADING_SEP_RE.sub("", text)
    return _TRAILING_SEP_RE.sub("", text).strip()


def _collapse(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def _compact(text: str | None) -> str:
    return normalize_for_match(text).replace(" ", "")


def _dedupe(names: list[str]) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for name in names:
        key = name.casefold()
        if key not in seen:
            seen.add(key)
            out.append(name)
    return out
