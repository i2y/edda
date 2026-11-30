"""Complete port of romancy internal/cron tests."""

import random
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from edda.cron import CronParseError, parse_cron

NY = ZoneInfo("America/New_York")
LONDON = ZoneInfo("Europe/London")
LORD_HOWE = ZoneInfo("Australia/Lord_Howe")
TOKYO = ZoneInfo("Asia/Tokyo")


def utc(year, month, day, hour, minute, sec=0):
    return datetime(year, month, day, hour, minute, sec, tzinfo=UTC)


def require_next(spec, start, want, loc):
    got = parse_cron(spec).next(start, loc)
    assert got is not None, f"Next({start}, {loc}) for {spec!r} returned None"
    assert got == want


# ---------------------------------------------------------------------------
# cron_test.go
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name,spec,field,bad",
    [
        ("too few fields", "* * * *", "fields", "* * * *"),
        ("seconds field", "0 * * * * *", "fields", "0 * * * * *"),
        ("empty item", "0 0,,3 * * *", "hour", "0,,3"),
        ("value out of range", "60 * * * *", "minute", "60"),
        ("month out of range", "0 0 1 13 *", "month", "13"),
        ("unknown month name", "0 0 1 FOO *", "month", "FOO"),
        ("range backwards", "0 10-2 * * *", "hour", "10-2"),
        ("zero step", "*/0 * * * *", "minute", "*/0"),
        ("step not a number", "*/x * * * *", "minute", "*/x"),
        ("last day syntax", "0 0 L * *", "day of month", "L"),
        ("weekday syntax", "0 0 15W * *", "day of month", "15W"),
        ("nth weekday syntax", "0 0 * * 5#3", "day of week", "5#3"),
        ("question mark", "0 0 ? * *", "day of month", "?"),
        ("hash syntax", "H 0 * * *", "minute", "H"),
        ("reboot descriptor", "@reboot", "descriptor", "@reboot"),
        ("every descriptor", "@every", "descriptor", "@every"),
        ("unknown descriptor", "@sometimes", "descriptor", "@sometimes"),
        ("february 30 never occurs", "0 0 30 2 *", "day of month", "30"),
        ("31st missing in all selected months", "0 0 31 4,6 *", "day of month", "31"),
        ("newline is not a field separator", "* * *\n* *", "fields", "* * *\\n* *"),
    ],
    ids=lambda x: x if isinstance(x, str) and len(x) < 30 else None,
)
def test_parse_errors(name, spec, field, bad):
    with pytest.raises(CronParseError) as caught:
        parse_cron(spec)
    msg = str(caught.value)
    assert field in msg and bad in msg, (msg, field, bad)


def test_parse_string_and_descriptors():
    fields = "  0,30   */6\t1-15/7 JAN,JUL *  "
    expr = parse_cron(fields)
    assert str(expr) == fields.strip()

    mixed = "@DaIlY"
    expr = parse_cron("  " + mixed + "\t")
    assert str(expr) == mixed


UTC_NEXT_CASES = [
    ("every minute", "* * * * *", utc(2026, 1, 15, 10, 30, 45), utc(2026, 1, 15, 10, 31)),
    ("hourly descriptor", "@hourly", utc(2026, 1, 15, 10, 30), utc(2026, 1, 15, 11, 0)),
    ("daily at three", "0 3 * * *", utc(2026, 1, 15, 2, 59, 59), utc(2026, 1, 15, 3, 0)),
    ("strictly after exact fire time", "0 3 * * *", utc(2026, 1, 15, 3, 0), utc(2026, 1, 16, 3, 0)),
    (
        "workday steps same day",
        "*/15 9-17 * * MON-FRI",
        utc(2026, 1, 16, 17, 44),
        utc(2026, 1, 16, 17, 45),
    ),
    (
        "workday steps across weekend",
        "*/15 9-17 * * MON-FRI",
        utc(2026, 1, 16, 17, 45),
        utc(2026, 1, 19, 9, 0),
    ),
    (
        "lists ranges and steps",
        "0,30 */6 1-15/7 JAN,JUL *",
        utc(2026, 1, 8, 11, 59),
        utc(2026, 1, 8, 12, 0),
    ),
    (
        "lists ranges and steps across months",
        "0,30 */6 1-15/7 JAN,JUL *",
        utc(2026, 1, 15, 18, 30),
        utc(2026, 7, 1, 0, 0),
    ),
    ("start with step", "5/20 * * * *", utc(2026, 1, 15, 10, 5), utc(2026, 1, 15, 10, 25)),
    (
        "start with step next hour",
        "5/20 * * * *",
        utc(2026, 1, 15, 10, 46),
        utc(2026, 1, 15, 11, 5),
    ),
    ("seven is sunday", "0 12 * * 7", utc(2026, 1, 18, 11, 59), utc(2026, 1, 18, 12, 0)),
    ("friday through sunday range", "0 9 * * 5-7", utc(2026, 1, 15, 10, 0), utc(2026, 1, 16, 9, 0)),
    (
        "weekday names are case insensitive",
        "0 9 * * mon-fri",
        utc(2026, 1, 18, 10, 0),
        utc(2026, 1, 19, 9, 0),
    ),
    (
        "month names in a stepped range",
        "0 0 1 jan-jul/2 *",
        utc(2026, 1, 1, 0, 0),
        utc(2026, 3, 1, 0, 0),
    ),
    (
        "day of month or day of week uses friday",
        "0 0 13 * 5",
        utc(2026, 1, 14, 0, 0),
        utc(2026, 1, 16, 0, 0),
    ),
    (
        "day of month or day of week uses thirteenth",
        "0 0 13 * 5",
        utc(2026, 1, 12, 0, 0),
        utc(2026, 1, 13, 0, 0),
    ),
    (
        "starred day of month requires both",
        "0 0 */2 * 1",
        utc(2026, 1, 6, 0, 0),
        utc(2026, 1, 19, 0, 0),
    ),
    ("year boundary", "0 0 1 1 *", utc(2026, 12, 31, 23, 59), utc(2027, 1, 1, 0, 0)),
    ("next leap day", "0 0 29 2 *", utc(2027, 1, 1, 0, 0), utc(2028, 2, 29, 0, 0)),
    (
        "leap day across non leap century",
        "0 0 29 2 *",
        utc(2096, 3, 1, 0, 0),
        utc(2104, 2, 29, 0, 0),
    ),
]


@pytest.mark.parametrize("name,spec,start,want", UTC_NEXT_CASES, ids=[c[0] for c in UTC_NEXT_CASES])
def test_utc_next(name, spec, start, want):
    require_next(spec, start, want, UTC)


DESCRIPTOR_CASES = [
    ("@yearly", utc(2026, 3, 5, 12, 0), utc(2027, 1, 1, 0, 0)),
    ("@annually", utc(2026, 3, 5, 12, 0), utc(2027, 1, 1, 0, 0)),
    ("@monthly", utc(2026, 3, 5, 12, 0), utc(2026, 4, 1, 0, 0)),
    ("@weekly", utc(2026, 1, 19, 12, 0), utc(2026, 1, 25, 0, 0)),
    ("@daily", utc(2026, 1, 19, 12, 0), utc(2026, 1, 20, 0, 0)),
    ("@midnight", utc(2026, 1, 19, 12, 0), utc(2026, 1, 20, 0, 0)),
    ("@hourly", utc(2026, 1, 19, 12, 30), utc(2026, 1, 19, 13, 0)),
]


@pytest.mark.parametrize("spec,start,want", DESCRIPTOR_CASES, ids=[c[0] for c in DESCRIPTOR_CASES])
def test_descriptor_equivalents(spec, start, want):
    require_next(spec, start, want, UTC)


def test_huge_step():
    require_next(
        "1/999999999999999999999999999999 * * * *",
        utc(2026, 1, 15, 10, 0),
        utc(2026, 1, 15, 10, 1),
        UTC,
    )


def test_ten_year_limit():
    expr = parse_cron("0 0 29 2 */7")
    assert expr.next(utc(2088, 2, 29, 0, 0), UTC) is None


# ---------------------------------------------------------------------------
# timezone_test.go
# ---------------------------------------------------------------------------


def _offset_at(ts, loc):
    return datetime.fromtimestamp(ts, UTC).astimezone(loc).utcoffset()


def zone_transitions_2026(loc):
    start = int(utc(2026, 1, 1, 0, 0).timestamp())
    end = int(utc(2027, 1, 1, 0, 0).timestamp())
    transitions = []
    cursor = start
    before = _offset_at(cursor, loc)
    while cursor < end and len(transitions) < 20:
        nxt = min(cursor + 3600, end)
        after = _offset_at(nxt, loc)
        if after != before:
            lo, hi = cursor, nxt
            while lo + 1 < hi:
                mid = (lo + hi) // 2
                if _offset_at(mid, loc) == before:
                    lo = mid
                else:
                    hi = mid
            at = datetime.fromtimestamp(hi, UTC)
            transitions.append({"at": at, "before": before, "after": after})
            before = after
            cursor = hi
        else:
            cursor = nxt
    return transitions


def find_transition(transitions, forward):
    for tr in transitions:
        if forward and tr["after"] > tr["before"]:
            return tr
        if not forward and tr["after"] < tr["before"]:
            return tr
    raise AssertionError(f"no {'forward' if forward else 'backward'} transition in {transitions}")


def require_expression_next(expr, start, want, loc):
    got = expr.next(start, loc)
    assert got is not None
    assert got == want


def same_clock_next_day(first, loc, hour, minute):
    local = first.astimezone(loc)
    d = local.date() + timedelta(days=1)
    return datetime(d.year, d.month, d.day, hour, minute, tzinfo=loc).astimezone(UTC)


def test_new_york_dst():
    loc = NY
    transitions = zone_transitions_2026(loc)
    spring = find_transition(transitions, True)
    fall = find_transition(transitions, False)

    half_past_two = parse_cron("30 2 * * *")
    require_expression_next(half_past_two, spring["at"] - timedelta(hours=2), spring["at"], loc)
    require_expression_next(
        half_past_two, spring["at"], same_clock_next_day(spring["at"], loc, 2, 30), loc
    )

    require_expression_next(
        half_past_two, (spring["at"] - timedelta(minutes=1)).astimezone(TOKYO), spring["at"], loc
    )

    hourly = parse_cron("0 * * * *")
    require_expression_next(hourly, spring["at"] - timedelta(minutes=1), spring["at"], loc)
    require_expression_next(hourly, spring["at"], spring["at"] + timedelta(hours=1), loc)

    half_past_one = parse_cron("30 1 * * *")
    first_half_past_one = fall["at"] - timedelta(minutes=30)
    require_expression_next(
        half_past_one, fall["at"] - timedelta(hours=2), first_half_past_one, loc
    )
    next_day_half_past_one = same_clock_next_day(first_half_past_one, loc, 1, 30)
    require_expression_next(half_past_one, first_half_past_one, next_day_half_past_one, loc)
    require_expression_next(
        half_past_one, first_half_past_one + timedelta(minutes=1), next_day_half_past_one, loc
    )

    first_one = fall["at"] - timedelta(hours=1)
    require_expression_next(hourly, fall["at"] - timedelta(minutes=90), first_one, loc)
    require_expression_next(hourly, first_one, fall["at"] + timedelta(hours=1), loc)


def test_london_dst():
    loc = LONDON
    transitions = zone_transitions_2026(loc)
    spring = find_transition(transitions, True)
    fall = find_transition(transitions, False)

    half_past_one = parse_cron("30 1 * * *")
    require_expression_next(half_past_one, spring["at"] - timedelta(minutes=90), spring["at"], loc)
    require_expression_next(
        half_past_one, spring["at"], same_clock_next_day(spring["at"], loc, 1, 30), loc
    )

    hourly = parse_cron("0 * * * *")
    require_expression_next(hourly, spring["at"] - timedelta(minutes=1), spring["at"], loc)
    require_expression_next(hourly, spring["at"], spring["at"] + timedelta(hours=1), loc)

    first_half_past_one = fall["at"] - timedelta(minutes=30)
    require_expression_next(
        half_past_one, fall["at"] - timedelta(minutes=90), first_half_past_one, loc
    )
    require_expression_next(
        half_past_one,
        first_half_past_one,
        same_clock_next_day(first_half_past_one, loc, 1, 30),
        loc,
    )

    first_one = fall["at"] - timedelta(hours=1)
    require_expression_next(hourly, fall["at"] - timedelta(minutes=90), first_one, loc)
    require_expression_next(hourly, first_one, fall["at"] + timedelta(hours=1), loc)

    noon = parse_cron("0 12 * * *")
    summer_start = spring["at"] + timedelta(hours=2)
    spring_day = spring["at"].astimezone(loc)
    want_noon = datetime(
        spring_day.year, spring_day.month, spring_day.day, 12, 0, tzinfo=loc
    ).astimezone(UTC)
    require_expression_next(noon, summer_start, want_noon, loc)


def test_lord_howe_dst():
    loc = LORD_HOWE
    transitions = zone_transitions_2026(loc)
    spring = find_transition(transitions, True)
    fall = find_transition(transitions, False)

    quarter_past_two = parse_cron("15 2 * * *")
    require_expression_next(
        quarter_past_two, spring["at"] - timedelta(minutes=90), spring["at"], loc
    )
    require_expression_next(
        quarter_past_two, spring["at"], same_clock_next_day(spring["at"], loc, 2, 15), loc
    )

    half_past_two = parse_cron("30 2 * * *")
    require_expression_next(half_past_two, spring["at"] - timedelta(minutes=1), spring["at"], loc)
    require_expression_next(half_past_two, spring["at"], spring["at"] + timedelta(hours=24), loc)

    quarter_to_two = parse_cron("45 1 * * *")
    first_quarter_to_two = fall["at"] - timedelta(minutes=15)
    require_expression_next(
        quarter_to_two, fall["at"] - timedelta(hours=1), first_quarter_to_two, loc
    )
    require_expression_next(
        quarter_to_two,
        first_quarter_to_two,
        same_clock_next_day(first_quarter_to_two, loc, 1, 45),
        loc,
    )

    half_past_two = parse_cron("30 2 * * *")
    require_expression_next(
        half_past_two, fall["at"] - timedelta(hours=1), fall["at"] + timedelta(hours=1), loc
    )


def test_tokyo_and_utc():
    require_next("0 9 * * *", utc(2026, 1, 14, 23, 30), utc(2026, 1, 15, 0, 0), TOKYO)
    require_next("30 23 * * *", utc(2026, 1, 15, 14, 0), utc(2026, 1, 15, 14, 30), TOKYO)
    require_next("*/20 1-5 * * *", utc(2026, 1, 15, 19, 50), utc(2026, 1, 15, 20, 0), TOKYO)

    require_next("15 4 * * *", utc(2026, 1, 15, 4, 0), utc(2026, 1, 15, 4, 15), UTC)
    require_next("0 0 1 * *", utc(2026, 1, 15, 4, 0), utc(2026, 2, 1, 0, 0), UTC)


class Field:
    def __init__(self, text, values):
        self.text = text
        self.values = set(values)
        self.star = text.startswith("*")


def all_values(lo, hi):
    return set(range(lo, hi + 1))


def stepped_values(start, end, step):
    return set(range(start, end + 1, step))


def list_field(values):
    return Field(",".join(str(v) for v in values), set(values))


def random_minute_field(rng):
    choice = rng.randrange(6)
    if choice == 0:
        return Field("*", all_values(0, 59))
    if choice == 1:
        step = rng.choice([2, 3, 5, 10, 15, 20])
        return Field(f"*/{step}", stepped_values(0, 59, step))
    if choice == 2:
        values = rng.sample(range(60), 1 + rng.randrange(5))
        return list_field(values)
    if choice == 3:
        lo = rng.randrange(45)
        hi = min(lo + 5 + rng.randrange(14), 59)
        return Field(f"{lo}-{hi}", stepped_values(lo, hi, 1))
    if choice == 4:
        lo = rng.randrange(30)
        hi = 35 + rng.randrange(25)
        step = 2 + rng.randrange(8)
        return Field(f"{lo}-{hi}/{step}", stepped_values(lo, hi, step))
    start = rng.randrange(20)
    step = 5 + rng.randrange(20)
    return Field(f"{start}/{step}", stepped_values(start, 59, step))


def random_hour_field(rng):
    choice = rng.randrange(6)
    if choice in (0, 1):
        return Field("*", all_values(0, 23))
    if choice == 2:
        step = rng.choice([2, 3, 4, 6, 8])
        return Field(f"*/{step}", stepped_values(0, 23, step))
    if choice == 3:
        values = rng.sample(range(24), 2 + rng.randrange(5))
        return list_field(values)
    if choice == 4:
        lo = rng.randrange(15)
        hi = min(lo + 4 + rng.randrange(8), 23)
        return Field(f"{lo}-{hi}", stepped_values(lo, hi, 1))
    lo = rng.randrange(8)
    hi = 12 + rng.randrange(12)
    step = 2 + rng.randrange(5)
    return Field(f"{lo}-{hi}/{step}", stepped_values(lo, hi, step))


def random_month_field(rng, month):
    if rng.randrange(10) < 7:
        return Field("*", all_values(1, 12))
    if rng.randrange(2) == 0:
        return Field(str(month), {month})
    nxt = month % 12 + 1
    return list_field([month, nxt])


def random_day_fields(rng, start, loc):
    local = start.astimezone(loc)
    days, weekdays = [], []
    for i in range(3):
        d = local.date() + timedelta(days=i)
        if d.day not in days:
            days.append(d.day)
        dow = (d.weekday() + 1) % 7
        if dow not in weekdays:
            weekdays.append(dow)
    all_dom = Field("*", all_values(1, 31))
    all_dow = Field("*", all_values(0, 6))
    dom_list = list_field(days)
    dow_list = list_field(weekdays)
    choice = rng.randrange(7)
    if choice in (0, 1, 2):
        return all_dom, all_dow
    if choice == 3:
        return dom_list, all_dow
    if choice == 4:
        if rng.randrange(2) == 0:
            return all_dom, Field("*/2", stepped_values(0, 6, 2))
        return all_dom, dow_list
    if choice == 5:
        return dom_list, Field("*/2", stepped_values(0, 6, 2))
    return dom_list, dow_list


class GeneratedExpression:
    def __init__(self, rng, start, loc):
        self.minute = random_minute_field(rng)
        self.hour = random_hour_field(rng)
        self.month = random_month_field(rng, start.astimezone(loc).month)
        self.dom, self.dow = random_day_fields(rng, start, loc)
        self.spec = " ".join(
            [self.minute.text, self.hour.text, self.dom.text, self.month.text, self.dow.text]
        )

    def matches(self, wall):
        if (
            wall.minute not in self.minute.values
            or wall.hour not in self.hour.values
            or wall.month not in self.month.values
        ):
            return False
        dom_match = wall.day in self.dom.values
        dow_match = (wall.weekday() + 1) % 7 in self.dow.values
        if self.dom.star or self.dow.star:
            return dom_match and dow_match
        return dom_match or dow_match


def wall_minute_key(instant, loc):
    local = instant.astimezone(loc)
    return datetime(local.year, local.month, local.day, local.hour, local.minute, tzinfo=UTC)


def brute_force_next(expr, start, loc, horizon):
    scan = (start - timedelta(hours=49)).replace(second=0, microsecond=0)
    end = start + horizon
    first_seen = {}
    previous = None
    at = scan
    while at <= end:
        key = wall_minute_key(at, loc)
        if previous is not None:
            diff = int((key - previous) / timedelta(minutes=1))
            if diff > 1:
                for skipped in range(1, diff):
                    missing = previous + timedelta(minutes=skipped)
                    if expr.matches(missing) and at > start:
                        return at, True
        if key not in first_seen:
            first_seen[key] = at
            if expr.matches(key) and at > start:
                return at, True
        previous = key
        at += timedelta(minutes=1)
    return None, False


def oracle_centers(loc):
    transitions = zone_transitions_2026(loc)
    if not transitions:
        return [datetime(2026, 3, 8, 7, 0, tzinfo=UTC)]
    return [tr["at"] for tr in transitions]


@pytest.mark.parametrize(
    "zone", ["America/New_York", "Europe/London", "Australia/Lord_Howe", "Asia/Tokyo", "UTC"]
)
def test_next_matches_minute_walk_oracle(zone):
    rng = random.Random(20260206)
    loc = ZoneInfo(zone) if zone != "UTC" else UTC
    for center in oracle_centers(loc):
        starts = [
            center - timedelta(hours=36),
            center - timedelta(hours=2),
            center - timedelta(minutes=1),
            center + timedelta(minutes=1),
            center + timedelta(minutes=90),
        ]
        for start in starts:
            for _ in range(4):
                generated = GeneratedExpression(rng, start, loc)
                expr = parse_cron(generated.spec)
                want, want_ok = brute_force_next(generated, start, loc, timedelta(days=14))
                assert want_ok, f"oracle found no fire within two weeks for {generated.spec!r}"
                got = expr.next(start, loc)
                assert got is not None
                assert got == want, (generated.spec, start, got, want)


@pytest.mark.parametrize(
    "zone", ["America/New_York", "Europe/London", "Australia/Lord_Howe", "Asia/Tokyo", "UTC"]
)
def test_wall_clock_fire_instants_are_monotonic(zone):
    loc = ZoneInfo(zone) if zone != "UTC" else UTC
    for center in oracle_centers(loc):
        scan_start = (center - timedelta(hours=6)).replace(second=0, microsecond=0)
        scan_end = center + timedelta(hours=6)
        first_seen = {}
        missing = {}
        previous = None
        at = scan_start
        while at <= scan_end:
            key = wall_minute_key(at, loc)
            if previous is not None:
                diff = int((key - previous) / timedelta(minutes=1))
                if diff > 1:
                    for skipped in range(1, diff):
                        missing[previous + timedelta(minutes=skipped)] = at
            if key not in first_seen:
                first_seen[key] = at
            previous = key
            at += timedelta(minutes=1)

        start_key = wall_minute_key(scan_start, loc)
        end_key = wall_minute_key(scan_end, loc)
        last = None
        wall = start_key
        while wall <= end_key:
            instant = first_seen.get(wall, missing.get(wall))
            assert instant is not None
            if last is not None:
                assert instant >= last
            last = instant
            wall += timedelta(minutes=1)
