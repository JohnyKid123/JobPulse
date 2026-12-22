"""Zero-dependency 5-field cron parser and next-run calculator."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from jobpulse.domain.clock import Clock, SystemClock

_FIELD_BOUNDS: tuple[tuple[int, int], ...] = (
    (0, 59),  # minute
    (0, 23),  # hour
    (1, 31),  # day of month
    (1, 12),  # month
    (0, 6),  # day of week, Sunday = 0
)

_MONTH_ALIASES = {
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

_DOW_ALIASES = {
    "SUN": 0,
    "MON": 1,
    "TUE": 2,
    "WED": 3,
    "THU": 4,
    "FRI": 5,
    "SAT": 6,
}

_MAX_LOOKAHEAD = timedelta(days=366 * 4)


class CronParseError(ValueError):
    """Raised when a cron expression cannot be parsed."""


def _parse_atom(token: str, field_index: int) -> int:
    raw = token.strip().upper()
    if field_index == 3 and raw in _MONTH_ALIASES:
        return _MONTH_ALIASES[raw]
    if field_index == 4 and raw in _DOW_ALIASES:
        return _DOW_ALIASES[raw]
    if not raw.isdigit():
        raise CronParseError(f"Invalid cron token '{token}'")
    value = int(raw)
    if field_index == 4 and value == 7:
        value = 0
    low, high = _FIELD_BOUNDS[field_index]
    if value < low or value > high:
        raise CronParseError(
            f"Cron value {value} out of range {low}-{high} for field {field_index}"
        )
    return value


def _expand_field(field: str, field_index: int) -> frozenset[int]:
    low, high = _FIELD_BOUNDS[field_index]
    values: set[int] = set()
    if not field:
        raise CronParseError("Empty cron field")

    for part in field.split(","):
        part = part.strip()
        if not part:
            raise CronParseError("Empty cron list entry")
        step = 1
        range_part = part
        if "/" in part:
            range_part, step_token = part.split("/", 1)
            if not step_token.isdigit() or int(step_token) <= 0:
                raise CronParseError(f"Invalid cron step '{step_token}'")
            step = int(step_token)
        if range_part == "*":
            start, end = low, high
        elif "-" in range_part:
            start_token, end_token = range_part.split("-", 1)
            start = _parse_atom(start_token, field_index)
            end = _parse_atom(end_token, field_index)
            if start > end:
                raise CronParseError(f"Invalid cron range '{range_part}'")
        else:
            start = end = _parse_atom(range_part, field_index)
            if step != 1 and "/" in part and range_part != "*":
                # Allow `5/10` as "starting at 5, every 10" through the field max.
                end = high
        values.update(range(start, end + 1, step))

    if not values:
        raise CronParseError(f"Cron field '{field}' matched no values")
    return frozenset(values)


@dataclass(frozen=True, slots=True)
class CronExpression:
    """Parsed 5-field cron expression (`minute hour dom month dow`)."""

    source: str
    minutes: frozenset[int]
    hours: frozenset[int]
    days_of_month: frozenset[int]
    months: frozenset[int]
    days_of_week: frozenset[int]
    dom_star: bool
    dow_star: bool

    @classmethod
    def parse(cls, expression: str) -> CronExpression:
        fields = expression.split()
        if len(fields) != 5:
            raise CronParseError(
                "Cron expression must have 5 fields: minute hour day-of-month month day-of-week"
            )
        expanded = [_expand_field(field, index) for index, field in enumerate(fields)]
        return cls(
            source=expression.strip(),
            minutes=expanded[0],
            hours=expanded[1],
            days_of_month=expanded[2],
            months=expanded[3],
            days_of_week=expanded[4],
            dom_star=fields[2] == "*",
            dow_star=fields[4] == "*",
        )

    def matches(self, instant: datetime) -> bool:
        moment = _as_utc(instant).replace(second=0, microsecond=0)
        if moment.minute not in self.minutes:
            return False
        if moment.hour not in self.hours:
            return False
        if moment.month not in self.months:
            return False
        return self._day_matches(moment)

    def _day_matches(self, moment: datetime) -> bool:
        # Python weekday: Monday=0 ... Sunday=6. Cron: Sunday=0 ... Saturday=6.
        cron_dow = (moment.weekday() + 1) % 7
        dom_ok = moment.day in self.days_of_month
        dow_ok = cron_dow in self.days_of_week
        if self.dom_star and self.dow_star:
            return True
        if self.dom_star:
            return dow_ok
        if self.dow_star:
            return dom_ok
        # Vixie cron: when both DOM and DOW are restricted, match either.
        return dom_ok or dow_ok

    def next_after(self, instant: datetime) -> datetime:
        """Return the next matching minute strictly after `instant`."""

        cursor = _as_utc(instant).replace(second=0, microsecond=0) + timedelta(minutes=1)
        deadline = cursor + _MAX_LOOKAHEAD
        while cursor <= deadline:
            if self.matches(cursor):
                return cursor
            cursor += timedelta(minutes=1)
        raise CronParseError(f"No next run found for cron '{self.source}'")

    def next_run(self, clock: Clock | None = None) -> datetime:
        active = clock or SystemClock()
        return self.next_after(active.now())


def parse_cron(expression: str) -> CronExpression:
    return CronExpression.parse(expression)


def next_run_after(
    expression: str,
    instant: datetime,
    clock: Clock | None = None,
) -> datetime:
    parsed = parse_cron(expression)
    if clock is not None:
        return parsed.next_after(clock.now())
    return parsed.next_after(instant)


def _as_utc(instant: datetime) -> datetime:
    if instant.tzinfo is None:
        return instant.replace(tzinfo=UTC)
    return instant.astimezone(UTC)
