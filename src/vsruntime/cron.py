"""Five-field cron expressions: minute hour day-of-month month day-of-week.

Lists (``1,15``), ranges (``mon-fri``), steps (``*/5``, ``10-50/10``), month
and day names, and ``@hourly @daily @weekly @monthly @yearly`` are understood.
As in cron, when both the day of the month and the day of the week are
restricted, a day matches if either does. Times are in the schedule's time
zone. A local time that a clock change skips does not fire; one that happens
twice fires the first time.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

_SHORT = {"@hourly": "0 * * * *", "@daily": "0 0 * * *", "@midnight": "0 0 * * *", "@weekly": "0 0 * * 0",
          "@monthly": "0 0 1 * *", "@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *"}
_MONTHS = {m: i + 1 for i, m in enumerate("jan feb mar apr may jun jul aug sep oct nov dec".split())}
_DAYS = {d: i for i, d in enumerate("sun mon tue wed thu fri sat".split())}
_FIELDS = (("minute", 0, 59, {}), ("hour", 0, 23, {}), ("day of month", 1, 31, {}), ("month", 1, 12, _MONTHS),
           ("day of week", 0, 7, _DAYS))


def _field(text: str, what: str, low: int, high: int, names: dict) -> tuple[set[int], bool]:
    out: set[int] = set()

    def num(s: str) -> int:
        s = s.lower()
        if s in names:
            return names[s]
        if not s.isdigit():
            raise ValueError(f"bad {what} '{s}' in a cron expression")
        n = int(s)
        if not low <= n <= high:
            raise ValueError(f"{what} {n} is out of range {low}-{high}")
        return n

    for part in text.split(","):
        rng, _, step = part.partition("/")
        every = int(step) if step.isdigit() and int(step) > 0 else None
        if step and every is None:
            raise ValueError(f"bad step '{step}' in a cron expression")
        if rng == "*":
            a, b = low, high
        elif "-" in rng:
            a, b = (num(x) for x in rng.split("-", 1))
            if a > b:
                raise ValueError(f"bad range '{rng}' in a cron expression")
        else:
            a = num(rng)
            b = high if every else a
        out.update(range(a, b + 1, every or 1))
    return out, text.startswith("*")


class Cron:
    def __init__(self, expr: str, tz: str | None = None):
        self.expr = expr.strip()
        parts = _SHORT.get(self.expr.lower(), self.expr).split()
        if len(parts) != 5:
            raise ValueError("a cron expression has five fields: minute hour day-of-month month day-of-week")
        parsed = [_field(p, *f) for p, f in zip(parts, _FIELDS)]
        self.minutes, self.hours, self.days, self.months = (sorted(p[0]) for p in parsed[:4])
        self.weekdays = {d % 7 for d in parsed[4][0]}
        self._any_day, self._any_weekday = parsed[2][1], parsed[4][1]
        try:
            self.tz = ZoneInfo(tz) if tz else timezone.utc
        except Exception as exc:
            raise ValueError(f"unknown time zone '{tz}'") from exc

    def _day_ok(self, d: datetime) -> bool:
        dom = d.day in self.days
        dow = (d.weekday() + 1) % 7 in self.weekdays
        if self._any_day or self._any_weekday:
            return dom and dow
        return dom or dow

    def next(self, after: float) -> float:
        """The first matching time later than ``after`` (seconds since 1970)."""
        t = datetime.fromtimestamp(after, self.tz).replace(tzinfo=None, second=0, microsecond=0) + timedelta(minutes=1)
        for _ in range(200_000):
            if t.month not in self.months:
                t = (t.replace(day=1, hour=0, minute=0) + timedelta(days=32)).replace(day=1)
                continue
            if not self._day_ok(t):
                t = t.replace(hour=0, minute=0) + timedelta(days=1)
                continue
            if t.hour not in self.hours:
                later = [h for h in self.hours if h > t.hour]
                t = t.replace(hour=later[0], minute=0) if later else t.replace(hour=0, minute=0) + timedelta(days=1)
                continue
            if t.minute not in self.minutes:
                later = [m for m in self.minutes if m > t.minute]
                t = t.replace(minute=later[0]) if later else t.replace(minute=0) + timedelta(hours=1)
                continue
            stamp = t.replace(tzinfo=self.tz).timestamp()
            back = datetime.fromtimestamp(stamp, self.tz)
            if (back.hour, back.minute) == (t.hour, t.minute) and stamp > after:
                return stamp
            t += timedelta(minutes=1)
        raise ValueError(f"the cron expression '{self.expr}' never matches")
