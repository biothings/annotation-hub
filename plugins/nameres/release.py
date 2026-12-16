"""Validate the dated Babel release named by RENCI's VERSION.txt marker."""

import re
from datetime import date


class NameResReleaseError(ValueError):
    """Raised when Babel release metadata is missing or malformed."""


_MONTHS = (
    "jan",
    "feb",
    "mar",
    "apr",
    "may",
    "jun",
    "jul",
    "aug",
    "sep",
    "oct",
    "nov",
    "dec",
)
_RELEASE_PATTERN = re.compile(
    r"(?P<year>\d{4})(?P<month>jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)"
    r"(?P<day>\d{1,2})"
)


def release_date(release: str) -> date:
    """Validate a Babel release identifier and return its calendar date."""
    match = _RELEASE_PATTERN.fullmatch(release) if isinstance(release, str) else None
    if match is None:
        raise NameResReleaseError(f"Invalid Babel release {release!r}")
    try:
        return date(
            int(match["year"]),
            _MONTHS.index(match["month"]) + 1,
            int(match["day"]),
        )
    except ValueError as exc:
        raise NameResReleaseError(f"Invalid Babel release {release!r}") from exc


def validate_release(release: str) -> str:
    """Return a safe Babel release identifier containing a valid calendar date."""
    release_date(release)
    return release


def parse_version_marker(marker: str) -> str:
    """Extract the release from the first line, as in ``Babel 2026jul22``."""
    if not isinstance(marker, str) or not marker.splitlines():
        raise NameResReleaseError("Babel VERSION.txt is empty")
    first_line = marker.splitlines()[0].strip()
    match = re.fullmatch(r"Babel\s+(\S+)", first_line)
    if match is None:
        raise NameResReleaseError(
            f"Invalid Babel VERSION.txt first line {first_line!r}"
        )
    return validate_release(match[1])
