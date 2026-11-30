"""Five-field cron expressions with wall-clock/DST semantics (SEMANTICS §10)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, tzinfo
from zoneinfo import ZoneInfo

MAX_SEARCH_DAYS = 3700

DESCRIPTORS = {
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@hourly": "0 * * * *",
}
MONTH_NAMES = {
    "JAN": 1,
    "FEB": 2,
    "MAR": 3,
    "APR": 4,
    "MAY": 5,
    "JUN": 6,
    "JUL": 7,
    "AUG": 8,
    "SEP": 9,
    "OCT": 10,
    "NOV": 11,
    "DEC": 12,
}
DOW_NAMES = {"SUN": 0, "MON": 1, "TUE": 2, "WED": 3, "THU": 4, "FRI": 5, "SAT": 6}


class CronParseError(ValueError):
    """Invalid cron expression."""


def _split_fields(text: str) -> list[str]:
    return [part for part in re.split(r"[ \t]+", text.strip()) if part]


def _digits(text: str) -> bool:
    return bool(text) and text.isdigit()


def _letters(text: str) -> bool:
    return bool(text) and text.isalpha()


def _saturated_decimal(text: str, limit: int) -> int:
    value = 0
    for char in text:
        digit = ord(char) - ord("0")
        if value > limit // 10 or (value == limit // 10 and digit > limit % 10):
            return limit
        value = value * 10 + digit
    return value


def _item_error(field: str, text: str, item: str, message: str) -> CronParseError:
    return CronParseError(f"invalid {field} field {text!r}: item {item!r}: {message}")


def _parse_endpoint(
    field: str,
    text: str,
    item: str,
    endpoint: str,
    minimum: int,
    maximum: int,
    names: dict[str, int] | None,
) -> int:
    if endpoint == "":
        raise _item_error(field, text, item, "empty range endpoint")
    if names and endpoint.upper() in names:
        return names[endpoint.upper()]
    if not _digits(endpoint):
        if _letters(endpoint) and names:
            raise _item_error(field, text, item, f"unknown name {endpoint!r}")
        raise _item_error(field, text, item, f"invalid value {endpoint!r}")
    value = int(endpoint)
    if value < minimum or value > maximum:
        raise _item_error(field, text, item, f"value {value} is outside {minimum}-{maximum}")
    return value


def _parse_item(
    field: str,
    text: str,
    item: str,
    minimum: int,
    maximum: int,
    names: dict[str, int] | None,
    fold_sunday: bool,
) -> int:
    base = item
    step = 1
    if "/" in item:
        parts = item.split("/")
        if len(parts) != 2:
            raise _item_error(field, text, item, "invalid step syntax")
        base, step_text = parts
        if not _digits(step_text):
            raise _item_error(field, text, item, f"step {step_text!r} is not a number")
        step = _saturated_decimal(step_text, maximum - minimum + 1)
        if step == 0:
            raise _item_error(field, text, item, "step must be at least 1")
    if base == "":
        raise _item_error(field, text, item, "missing range")

    if base == "*":
        lo, hi = minimum, maximum
    elif "-" in base:
        parts = base.split("-")
        if len(parts) != 2:
            raise _item_error(field, text, item, "invalid range syntax")
        lo = _parse_endpoint(field, text, item, parts[0], minimum, maximum, names)
        hi = _parse_endpoint(field, text, item, parts[1], minimum, maximum, names)
        if lo > hi:
            raise _item_error(field, text, item, f"range start {lo} is greater than range end {hi}")
    else:
        lo = _parse_endpoint(field, text, item, base, minimum, maximum, names)
        hi = max(maximum, lo) if "/" in item else lo
        if "/" in item:
            hi = maximum

    bits = 0
    value = lo
    while True:
        bit = 0 if fold_sunday and value == 7 else value
        bits |= 1 << bit
        if step > hi - value:
            break
        value += step
    return bits


def _parse_field(
    field: str,
    text: str,
    minimum: int,
    maximum: int,
    names: dict[str, int] | None = None,
    fold_sunday: bool = False,
) -> int:
    bits = 0
    for item in text.split(","):
        if item == "":
            raise CronParseError(f"invalid {field} field {text!r}: empty item")
        bits |= _parse_item(field, text, item, minimum, maximum, names, fold_sunday)
    return bits


def _bit_list(bits: int, minimum: int, maximum: int) -> list[int]:
    return [value for value in range(minimum, maximum + 1) if bits & (1 << value)]


def _days_can_occur(dom: int, months: int) -> bool:
    for month in range(1, 13):
        if not months & (1 << month):
            continue
        max_day = 29 if month == 2 else 30 if month in (4, 6, 9, 11) else 31
        if any(dom & (1 << day) for day in range(1, max_day + 1)):
            return True
    return False


def _add_years_go(dt: datetime, years: int) -> datetime:
    """datetime + calendar years with Go time.Date normalization."""
    year = dt.year + years
    month = dt.month
    day = dt.day
    while True:
        try:
            return dt.replace(year=year, month=month, day=day)
        except ValueError:
            # Go's Date normalizes February 29 in a non-leap year to March 1.
            month += 1
            day = 1
            if month == 13:
                month = 1
                year += 1


def _sunday0(d: date) -> int:
    return (d.weekday() + 1) % 7


def _same_wall_minute(got: datetime, wall: datetime) -> bool:
    return (
        got.year == wall.year
        and got.month == wall.month
        and got.day == wall.day
        and got.hour == wall.hour
        and got.minute == wall.minute
        and got.second == 0
        and got.microsecond == 0
    )


def _resolve_wall(wall: datetime, loc: tzinfo) -> datetime | None:
    """First UTC instant of a wall minute, or the instant after its gap."""
    candidates: list[datetime] = []
    fold_data: list[tuple[timedelta, datetime]] = []
    for fold in (0, 1):
        aware = wall.replace(tzinfo=loc, fold=fold)
        offset = aware.utcoffset() or timedelta(0)
        utc_naive = wall - offset
        instant = utc_naive.replace(tzinfo=UTC)
        roundtrip = instant.astimezone(loc).replace(tzinfo=None)
        fold_data.append((offset, instant))
        if _same_wall_minute(roundtrip, wall):
            candidates.append(instant.replace(tzinfo=None))
    if candidates:
        return min(candidates)

    before, _ = fold_data[0]
    after, _ = fold_data[1]
    if after <= before:
        return None
    # In a forward gap the fold candidates bracket the transition. Find the
    # first second whose offset is the after-transition offset.
    low = int((wall - after).replace(tzinfo=UTC).timestamp())
    high = int((wall - before).replace(tzinfo=UTC).timestamp())
    while low < high:
        mid = (low + high) // 2
        at = datetime.fromtimestamp(mid, UTC)
        if at.astimezone(loc).utcoffset() == before:
            low = mid + 1
        else:
            high = mid
    return datetime.fromtimestamp(low, UTC).replace(tzinfo=None)


@dataclass(frozen=True)
class CronExpression:
    original: str
    dom: int
    months: int
    dow: int
    minute_list: tuple[int, ...]
    hour_list: tuple[int, ...]
    dom_star: bool
    dow_star: bool

    def __str__(self) -> str:
        return self.original

    def matches_date(self, d: date) -> bool:
        if not self.months & (1 << d.month):
            return False
        dom_match = bool(self.dom & (1 << d.day))
        dow_match = bool(self.dow & (1 << _sunday0(d)))
        if self.dom_star or self.dow_star:
            return dom_match and dow_match
        return dom_match or dow_match

    def next(self, t: datetime, loc: tzinfo | str | None = None) -> datetime | None:
        """First fire strictly after t, as an aware UTC datetime (or None)."""
        if loc is None:
            loc = UTC
        elif isinstance(loc, str):
            loc = ZoneInfo(loc)
        if t.tzinfo is None:
            t = t.replace(tzinfo=UTC)
        t_utc = t.astimezone(UTC)
        local = t_utc.astimezone(loc)
        limit_local = _add_years_go(local, 10)
        limit = limit_local.astimezone(UTC).replace(tzinfo=None)

        start_wall = local.replace(second=0, microsecond=0, tzinfo=None) + timedelta(minutes=1)
        start_date = start_wall.date()
        for day_offset in range(MAX_SEARCH_DAYS):
            current_date = start_date + timedelta(days=day_offset)
            if not self.matches_date(current_date):
                continue
            hours = self.hour_list
            if day_offset == 0:
                hours = tuple(h for h in hours if h >= start_wall.hour)
            for hour in hours:
                minutes = self.minute_list
                if day_offset == 0 and hour == start_wall.hour:
                    minutes = tuple(m for m in minutes if m >= start_wall.minute)
                for minute in minutes:
                    wall = datetime.combine(current_date, time(hour, minute))
                    instant_naive = _resolve_wall(wall, loc)
                    if instant_naive is None:
                        continue
                    instant = instant_naive.replace(tzinfo=UTC)
                    if instant <= t_utc:
                        continue
                    if instant_naive > limit:
                        return None
                    return instant
        return None


def parse_cron(spec: str) -> CronExpression:
    """Parse a five-field cron expression or a standard descriptor."""
    trimmed = spec.strip()
    fields = _split_fields(trimmed)
    if len(fields) == 1 and fields[0].startswith("@"):
        replacement = DESCRIPTORS.get(fields[0].lower())
        if replacement is None:
            raise CronParseError(f"unknown cron descriptor {fields[0]!r}")
        fields = _split_fields(replacement)
    elif len(fields) != 5:
        raise CronParseError(
            f"invalid cron expression {trimmed!r}: got {len(fields)} fields, want 5 fields"
        )

    minutes = _parse_field("minute", fields[0], 0, 59)
    hours = _parse_field("hour", fields[1], 0, 23)
    dom = _parse_field("day of month", fields[2], 1, 31)
    months = _parse_field("month", fields[3], 1, 12, MONTH_NAMES)
    dow = _parse_field("day of week", fields[4], 0, 7, DOW_NAMES, True)
    dom_star = fields[2].startswith("*")
    dow_star = fields[4].startswith("*")
    if dow_star and not _days_can_occur(dom, months):
        raise CronParseError(
            f"invalid day of month field {fields[2]!r}: no selected day of month occurs in the selected months"
        )
    return CronExpression(
        trimmed,
        dom,
        months,
        dow,
        tuple(_bit_list(minutes, 0, 59)),
        tuple(_bit_list(hours, 0, 23)),
        dom_star,
        dow_star,
    )
