"""CSV import helpers for comment analysis."""

from __future__ import annotations

from typing import Iterable

import pandas as pd


COMMENT_COLUMN_CANDIDATES = (
    "text",
    "comment",
    "comment_text",
    "displayMessage",
    "message",
    "content",
    "body",
    "review",
    "feedback",
    "tweet_text",
    "full_text",
)


def _matching_column(columns: Iterable[object]) -> object | None:
    by_name = {str(column).strip().casefold(): column for column in columns}
    for candidate in COMMENT_COLUMN_CANDIDATES:
        match = by_name.get(candidate.casefold())
        if match is not None:
            return match
    return None


def comments_from_frame(frame: pd.DataFrame) -> list[str]:
    """Return non-empty comments from the first recognized text column."""
    comment_column = _matching_column(frame.columns)
    if comment_column is None:
        expected = ", ".join(COMMENT_COLUMN_CANDIDATES)
        raise ValueError(f"CSV must include a comment text column such as: {expected}.")

    comments = frame[comment_column].astype("string").fillna("").str.strip()
    clean_comments = [comment for comment in comments.tolist() if comment]
    if not clean_comments:
        raise ValueError("CSV must include at least one non-empty comment row.")
    return clean_comments


def load_comments_from_csv(path_or_buffer: object) -> list[str]:
    return comments_from_frame(pd.read_csv(path_or_buffer))
