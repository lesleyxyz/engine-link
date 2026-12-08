"""Tag reading for the Local provider, one test per tag family plus the value parsers.

The helpers at the top (``copy_tone``, ``tag_file``, ``jpeg_bytes``) are shared with the
other Local tests: they write real tags with mutagen onto copies of the committed tones.
"""

from __future__ import annotations

import base64
import io
import shutil
from datetime import date
from pathlib import Path
from typing import Any

import mutagen
import pytest
from mutagen.flac import FLAC, Picture
from mutagen.id3 import (
    APIC,
    ID3,
    TALB,
    TBPM,
    TCON,
    TDRC,
    TIT2,
    TKEY,
    TPE1,
    TPE4,
    TPOS,
    TPUB,
    TRCK,
    TSRC,
    TXXX,
)
from mutagen.mp4 import MP4Cover, MP4FreeForm, MP4Tags
from PIL import Image

import hub.providers.local.tags as tags_mod
from hub.providers.local.tags import (
    TagReadError,
    metadata_from_filename,
    parse_bpm,
    parse_date,
    parse_isrc,
    parse_number,
    read_artwork,
    read_tags,
    split_artists,
    split_title_mix,
)

# --------------------------------------------------------------------------------------
# Helpers (imported by test_local_provider.py and test_local_resolver.py)
# --------------------------------------------------------------------------------------

AUDIO_DIR = Path(__file__).parent / "fixtures" / "audio"


def jpeg_bytes(color: tuple[int, int, int] = (200, 30, 30), size: int = 48) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (size, size), color).save(buf, "JPEG")
    return buf.getvalue()


def copy_tone(ext: str, dest: Path) -> Path:
    """Copy ``tone.<ext>`` to ``dest`` (parents created)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(AUDIO_DIR / f"tone.{ext}", dest)
    return dest


def _id3_frames(fields: dict[str, Any]) -> list[Any]:
    frames: list[Any] = []
    simple = {
        "title": TIT2,
        "album": TALB,
        "genre": TCON,
        "label": TPUB,
        "bpm": TBPM,
        "key": TKEY,
        "isrc": TSRC,
        "date": TDRC,
        "track": TRCK,
        "disc": TPOS,
    }
    for name, cls in simple.items():
        if name in fields:
            frames.append(cls(encoding=3, text=[str(fields[name])]))
    if "artists" in fields:
        frames.append(TPE1(encoding=3, text=list(fields["artists"])))
    if "remixers" in fields:
        frames.append(TPE4(encoding=3, text=list(fields["remixers"])))
    for desc, value in fields.get("txxx", {}).items():
        frames.append(TXXX(encoding=3, desc=desc, text=[value]))
    for i, (kind, data) in enumerate(fields.get("pictures", [])):
        frames.append(APIC(encoding=3, mime="image/jpeg", type=kind, desc=f"p{i}", data=data))
    return frames


def _vorbis_fields(fields: dict[str, Any]) -> dict[str, list[str]]:
    names = {
        "title": "TITLE",
        "album": "ALBUM",
        "genre": "GENRE",
        "label": "LABEL",
        "bpm": "BPM",
        "key": "INITIALKEY",
        "isrc": "ISRC",
        "date": "DATE",
        "track": "TRACKNUMBER",
        "disc": "DISCNUMBER",
    }
    out = {names[k]: [str(v)] for k, v in fields.items() if k in names}
    if "artists" in fields:
        out["ARTIST"] = list(fields["artists"])
    if "remixers" in fields:
        out["REMIXER"] = list(fields["remixers"])
    for name, value in fields.get("vorbis", {}).items():
        out[name] = [value]
    return out


def _flac_picture(kind: int, data: bytes) -> Picture:
    picture = Picture()
    picture.type = kind
    picture.mime = "image/jpeg"
    picture.data = data
    return picture


def tag_file(path: Path, **fields: Any) -> Path:
    """Replace all tags of ``path`` with ``fields`` in the file's native tag family.

    Common fields: title, artists (list), album, genre, label, bpm, key, isrc, remixers
    (list), date, track, disc, pictures (list of (picture type, bytes)). Family-specific
    extras: ``txxx`` (ID3 TXXX by description), ``freeform`` (MP4 ``----`` atoms by
    name), ``vorbis`` (raw Vorbis comments).
    """
    audio = mutagen.File(path)
    assert audio is not None, path
    suffix = path.suffix.lower()
    if suffix in (".mp3", ".wav", ".aiff", ".aif"):
        if audio.tags is None:
            audio.add_tags()
        audio.tags.clear()
        for frame in _id3_frames(fields):
            audio.tags.add(frame)
    elif suffix == ".m4a":
        tags: MP4Tags = audio.tags
        tags.clear()
        atoms = {"title": "\xa9nam", "album": "\xa9alb", "genre": "\xa9gen", "label": "\xa9pub"}
        for name, atom in atoms.items():
            if name in fields:
                tags[atom] = [str(fields[name])]
        if "artists" in fields:
            tags["\xa9ART"] = list(fields["artists"])
        if "date" in fields:
            tags["\xa9day"] = [str(fields["date"])]
        if "bpm" in fields:
            tags["tmpo"] = [int(float(fields["bpm"]))]
        if "track" in fields:
            tags["trkn"] = [(int(fields["track"]), 0)]
        if "disc" in fields:
            tags["disk"] = [(int(fields["disc"]), 0)]
        freeform = dict(fields.get("freeform", {}))
        if "key" in fields:
            freeform.setdefault("initialkey", fields["key"])
        if "isrc" in fields:
            freeform.setdefault("ISRC", fields["isrc"])
        if "remixers" in fields:
            freeform.setdefault("REMIXER", "; ".join(fields["remixers"]))
        for name, value in freeform.items():
            tags[f"----:com.apple.iTunes:{name}"] = [MP4FreeForm(str(value).encode())]
        if fields.get("pictures"):
            tags["covr"] = [
                MP4Cover(data, imageformat=MP4Cover.FORMAT_JPEG) for _, data in fields["pictures"]
            ]
    elif suffix in (".flac", ".ogg"):
        for name in list(audio.tags.keys()):
            del audio.tags[name]
        for name, values in _vorbis_fields(fields).items():
            audio.tags[name] = values
        if isinstance(audio, FLAC):
            audio.clear_pictures()
            for kind, data in fields.get("pictures", []):
                audio.add_picture(_flac_picture(kind, data))
        elif fields.get("pictures"):
            audio.tags["METADATA_BLOCK_PICTURE"] = [
                base64.b64encode(_flac_picture(kind, data).write()).decode("ascii")
                for kind, data in fields["pictures"]
            ]
    else:
        raise ValueError(f"unsupported fixture format: {path}")
    audio.save()
    return path


# --------------------------------------------------------------------------------------
# read_tags per format
# --------------------------------------------------------------------------------------


def test_mp3_id3_fields(tmp_path: Path) -> None:
    art = jpeg_bytes()
    path = tag_file(
        copy_tone("mp3", tmp_path / "a.mp3"),
        title="Strobe (Extended Mix)",
        artists=["Deadmau5", "Guest"],
        album="For Lack",
        genre="Progressive House",
        label="mau5trap",
        bpm="128.00",
        key="Am",
        isrc="us-rc1-76-07839",
        remixers=["Rmx One; Rmx Two"],
        date="2021-03-05",
        track="3/12",
        disc="1/2",
        pictures=[(3, art)],
    )
    info = read_tags(path)
    assert info.title == "Strobe"
    assert info.mix == "Extended Mix"
    assert info.artists == ["Deadmau5", "Guest"]
    assert info.album == "For Lack"
    assert info.genre == "Progressive House"
    assert info.label == "mau5trap"
    assert info.bpm == 128.0
    assert (info.key_camelot, info.key_text) == ("8A", "A min")
    assert info.isrc == "USRC17607839"
    assert info.remixers == ["Rmx One", "Rmx Two"]
    assert info.release_date == date(2021, 3, 5)
    assert info.year == 2021
    assert (info.track_no, info.disc_no) == (3, 1)
    assert info.duration_ms is not None and 1900 <= info.duration_ms <= 2200
    assert info.has_artwork is True
    assert read_artwork(path) == art


def test_mp3_txxx_fallbacks_and_v23_slash(tmp_path: Path) -> None:
    path = tag_file(
        copy_tone("mp3", tmp_path / "b.mp3"),
        title="Tune",
        artists=["AC/DC"],
        txxx={"Initial Key": "11B", "LABEL": "Txxx Label", "ISRC": "GBAYE0601498"},
    )
    # ID3v2.3 joins multiple values with "/": that stays one artist (ambiguous).
    ID3(path).save(path, v2_version=3)
    info = read_tags(path)
    assert info.artists == ["AC/DC"]
    assert info.key_camelot == "11B"
    assert info.label == "Txxx Label"
    assert info.isrc == "GBAYE0601498"
    assert info.has_artwork is False
    assert read_artwork(path) is None


def test_m4a_atoms(tmp_path: Path) -> None:
    art = jpeg_bytes((10, 200, 10))
    path = tag_file(
        copy_tone("m4a", tmp_path / "c.m4a"),
        title="Delta (VIP)",
        artists=["Bob"],
        label="Atom Label",
        bpm=126,
        key="8A",
        isrc="usrc17607839",
        remixers=["Remixer"],
        date="2019",
        track=4,
        disc=2,
        pictures=[(3, art)],
    )
    info = read_tags(path)
    assert (info.title, info.mix) == ("Delta", "VIP")
    assert info.artists == ["Bob"]
    assert info.label == "Atom Label"
    assert info.bpm == 126.0
    assert info.key_camelot == "8A"
    assert info.isrc == "USRC17607839"
    assert info.remixers == ["Remixer"]
    assert info.release_date is None and info.year == 2019
    assert (info.track_no, info.disc_no) == (4, 2)
    assert info.has_artwork is True
    assert read_artwork(path) == art


def test_m4a_decimal_freeform_bpm_wins_over_tmpo(tmp_path: Path) -> None:
    path = tag_file(
        copy_tone("m4a", tmp_path / "d.m4a"), title="T", bpm=126, freeform={"BPM": "126.5"}
    )
    assert read_tags(path).bpm == 126.5


def test_flac_vorbis_comments(tmp_path: Path) -> None:
    small, big = jpeg_bytes(size=16), jpeg_bytes(size=96)
    path = tag_file(
        copy_tone("flac", tmp_path / "e.flac"),
        title="Echo [Dub]",
        artists=["A", "B"],
        label="Vorbis Label",
        bpm="128,5",
        key="F#m",
        isrc="GB-AYE-06-01498",
        remixers=["R1", "R2"],
        date="2020-01-02",
        track="7",
        disc="1",
        pictures=[(0, big), (4, small)],
    )
    info = read_tags(path)
    assert (info.title, info.mix) == ("Echo", "Dub")
    assert info.artists == ["A", "B"]
    assert info.label == "Vorbis Label"
    assert info.bpm == 128.5
    assert (info.key_camelot, info.key_text) == ("11A", "F# min")
    assert info.isrc == "GBAYE0601498"
    assert info.remixers == ["R1", "R2"]
    assert info.release_date == date(2020, 1, 2)
    assert info.track_no == 7
    assert info.has_artwork is True
    # No front cover among the pictures: the largest one wins.
    assert read_artwork(path) == big


def test_ogg_vorbis_comments(tmp_path: Path) -> None:
    art = jpeg_bytes((0, 0, 255))
    path = tag_file(
        copy_tone("ogg", tmp_path / "f.ogg"),
        title="Foxtrot (Bootleg)",
        artists=["Eve / Zoe"],
        vorbis={"KEY": "Abmin", "ORGANIZATION": "Org Label", "YEAR": "1999"},
        pictures=[(3, art)],
    )
    info = read_tags(path)
    assert (info.title, info.mix) == ("Foxtrot", "Bootleg")
    assert info.artists == ["Eve", "Zoe"]
    assert info.key_camelot == "1A"
    assert info.label == "Org Label"
    assert info.year == 1999 and info.release_date is None
    assert info.has_artwork is True
    assert read_artwork(path) == art


def test_aiff_and_wav_id3_chunks(tmp_path: Path) -> None:
    aiff = tag_file(
        copy_tone("aiff", tmp_path / "g.aiff"),
        title="Golf",
        artists=["Gus"],
        label="Aiff Label",
        txxx={"INITIALKEY": "1m"},  # Open Key 1m == 8A
    )
    wav = tag_file(copy_tone("wav", tmp_path / "h.wav"), title="Hotel", artists=["Hal"], key="C")
    a, w = read_tags(aiff), read_tags(wav)
    assert (a.title, a.artists, a.label, a.key_camelot) == ("Golf", ["Gus"], "Aiff Label", "8A")
    assert (w.title, w.artists, w.key_camelot) == ("Hotel", ["Hal"], "8B")
    assert a.duration_ms and w.duration_ms


def test_untagged_file_reads_duration_only(tmp_path: Path) -> None:
    info = read_tags(copy_tone("wav", tmp_path / "plain.wav"))  # the fixture WAV has no tags
    assert info.title is None and info.artists == []
    assert info.duration_ms is not None and info.duration_ms > 1000
    assert info.has_artwork is False


def test_odd_frames_keep_duration_and_artwork(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tag_file(copy_tone("mp3", tmp_path / "odd.mp3"), title="T", pictures=[(3, jpeg_bytes())])

    def explode(*args: Any) -> None:
        raise ValueError("unexpected frame layout")

    monkeypatch.setattr(tags_mod, "_fill", explode)
    info = read_tags(path)  # a playable file is not treated as corrupt
    assert info.duration_ms and info.has_artwork is True and info.title is None


def test_front_cover_preferred_over_larger_picture(tmp_path: Path) -> None:
    front, back = jpeg_bytes(size=16), jpeg_bytes(size=128)
    path = tag_file(
        copy_tone("mp3", tmp_path / "p.mp3"), title="P", pictures=[(4, back), (3, front)]
    )
    assert read_artwork(path) == front


def test_corrupt_and_empty_files_raise(tmp_path: Path) -> None:
    broken = tmp_path / "broken.mp3"
    broken.write_bytes(bytes(range(256)) * 40)
    empty = tmp_path / "empty.m4a"
    empty.write_bytes(b"")
    for path in (broken, empty):
        with pytest.raises(TagReadError) as err:
            read_tags(path)
        assert err.value.transient is False
        assert read_artwork(path) is None


def test_missing_file_is_a_transient_error(tmp_path: Path) -> None:
    with pytest.raises(TagReadError) as err:
        read_tags(tmp_path / "nope.mp3")
    assert err.value.transient is True


def test_control_characters_are_sanitized(tmp_path: Path) -> None:
    path = tag_file(
        copy_tone("flac", tmp_path / "x.flac"), title="Bad\x00Title\x07", artists=["  A\tB "]
    )
    info = read_tags(path)
    assert info.title == "Bad Title"
    assert info.artists == ["A B"]


# --------------------------------------------------------------------------------------
# Value parsers
# --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("title", "expected"),
    [
        ("Strobe (Extended Mix)", ("Strobe", "Extended Mix")),
        ("Song (Artist Remix)", ("Song", "Artist Remix")),
        ("Song [Radio Edit]", ("Song", "Radio Edit")),
        ("Song (VIP)", ("Song", "VIP")),
        ("Song (Dub)", ("Song", "Dub")),
        ("Song (Rework)", ("Song", "Rework")),
        ("Song (Bootleg)", ("Song", "Bootleg")),
        ("Song (feat. X) (Original Mix)", ("Song (feat. X)", "Original Mix")),
        ("Song (feat. X)", ("Song (feat. X)", None)),
        ("Song (Deluxe Edition)", ("Song (Deluxe Edition)", None)),
        ("Song (Remixed)", ("Song (Remixed)", None)),
        ("(Extended Mix)", ("(Extended Mix)", None)),
        ("Song (Extended Mix) Live", ("Song (Extended Mix) Live", None)),
    ],
)
def test_split_title_mix(title: str, expected: tuple[str, str | None]) -> None:
    assert split_title_mix(title) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("128", 128.0),
        ("128.00", 128.0),
        ("128,5", 128.5),
        (" 174 BPM", 174.0),
        (126, 126.0),
        (127.456, 127.46),
        ("0", None),
        ("fast", None),
        ("", None),
        (None, None),
        (True, None),
        ("12800", None),
    ],
)
def test_parse_bpm(value: Any, expected: float | None) -> None:
    assert parse_bpm(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("USRC17607839", "USRC17607839"),
        ("us-rc1-76-07839", "USRC17607839"),
        (" GB AYE 06 01498 ", "GBAYE0601498"),
        ("USRC1760783", None),
        ("1SRC17607839", None),
        ("not an isrc", None),
        (None, None),
    ],
)
def test_parse_isrc(value: Any, expected: str | None) -> None:
    assert parse_isrc(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2021-03-05", (date(2021, 3, 5), 2021)),
        ("2019-07-01T07:00:00Z", (date(2019, 7, 1), 2019)),
        ("2021", (None, 2021)),
        ("2021-03", (None, 2021)),
        ("2021-02-30", (None, 2021)),
        ("0000", (None, None)),
        ("someday", (None, None)),
        (None, (None, None)),
    ],
)
def test_parse_date(value: Any, expected: tuple[date | None, int | None]) -> None:
    assert parse_date(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [("3/12", 3), ("03", 3), (7, 7), ((4, 10), 4), ((0, 0), None), ("A1", None), ("", None)],
)
def test_parse_number(value: Any, expected: int | None) -> None:
    assert parse_number(value) == expected


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        (["A; B"], ["A", "B"]),
        (["A;B;"], ["A", "B"]),
        (["A / B"], ["A", "B"]),
        (["AC/DC"], ["AC/DC"]),
        (["Simon & Garfunkel"], ["Simon & Garfunkel"]),
        (["Earth, Wind & Fire"], ["Earth, Wind & Fire"]),
        (["A", "B; C"], ["A", "B; C"]),
        (["A", "a", " "], ["A"]),
        ([], []),
    ],
)
def test_split_artists(values: list[str], expected: list[str]) -> None:
    assert split_artists(values) == expected


@pytest.mark.parametrize(
    ("stem", "title", "artists", "track_no"),
    [
        ("01 - Artist - Title (Extended Mix)", "Title (Extended Mix)", ["Artist"], 1),
        ("01. Title", "Title", [], 1),
        ("07 Title", "Title", [], 7),
        ("12 - Title", "Title", [], 12),
        ("Artist - Title", "Title", ["Artist"], None),
        ("50 Cent - In Da Club", "In Da Club", ["50 Cent"], None),
        ("808 State - Pacific", "Pacific", ["808 State"], None),
        ("2 Unlimited - Get Ready", "Get Ready", ["2 Unlimited"], None),
        ("Artist_-_Title", "Title", ["Artist"], None),
        ("just a name", "just a name", [], None),
        (" - ", "-", [], None),
    ],
)
def test_metadata_from_filename(
    stem: str, title: str, artists: list[str], track_no: int | None
) -> None:
    info = metadata_from_filename(stem)
    assert (info.title, info.artists, info.track_no) == (title, artists, track_no)
