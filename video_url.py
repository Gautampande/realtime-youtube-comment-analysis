"""YouTube URL parsing helpers."""

from __future__ import annotations

from urllib.parse import parse_qs, urlparse


YOUTUBE_HOSTS = {"youtube.com", "www.youtube.com", "m.youtube.com"}
VIDEO_ID_LENGTH = 11


def _valid_video_id(value: str) -> str | None:
    candidate = value.strip()
    if len(candidate) != VIDEO_ID_LENGTH:
        return None
    if not all(character.isalnum() or character in "_-" for character in candidate):
        return None
    return candidate


def extract_video_id(url: str) -> str | None:
    """Extract a video ID from supported YouTube URL formats."""
    parsed = urlparse(url.strip())
    host = parsed.netloc.casefold().split(":", maxsplit=1)[0]

    if host == "youtu.be":
        return _valid_video_id(parsed.path.lstrip("/").split("/", maxsplit=1)[0])

    if host not in YOUTUBE_HOSTS:
        return None

    if parsed.path == "/watch":
        values = parse_qs(parsed.query).get("v", [])
        return _valid_video_id(values[0]) if values else None

    path_parts = parsed.path.strip("/").split("/")
    if len(path_parts) == 2 and path_parts[0] in {"embed", "live", "shorts"}:
        return _valid_video_id(path_parts[1])
    return None
