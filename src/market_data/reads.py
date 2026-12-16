"""The read path behind the typed calls (README: Interface; Build plan, Phase 4).

A read is a list of trade dates. For each date it names the fetch units it touches and the query that cuts the answer
from them. `run` makes sure each date's units are stored (fetching what's missing, a few dates ahead of the one being
answered) and yields one Arrow table per date, so a long range never has to fit in memory.

- Regular hours only (README: decided 2026-11-22); asking for another session is an error until its fetch window
  is settled. Rows outside RTH stored with a unit (the 09:30:00 snapshot) are never returned.
- Coarser snapshot intervals are cut from stored finer ones: k minutes from 1-minute rows, k seconds from 1-second
  rows, keeping the rows on the k grid (README: Open questions, resolutions). 1 second and ticks are fetched per
  contract, unless a whole chain is asked for by name (`/chain`).
- A chain without an expiration is the nearest expiration on or after the date (Trey, 2026-12-04), found in the
  date's quote list.
- A date that may still be incomplete is refused (NotStorable, a 409; Trey, 2026-12-04): yesterday counts as
  complete from 03:00 ET (fetcher: the date-completeness monitor's result).
- Index bars are built from 1-second levels: the bar [start, end) takes the levels in (start, end], so open is the
  first level after start and close the level at end (Trey, 2026-12-04). Bars run from the session's open; the last
  one ends at the close. Bars with no levels are left out.
- Times come back time-zone aware in ET; `unit_id` and `interval_ms` (which would show the stored interval, not the
  one asked for) are left out.
"""
from __future__ import annotations

import collections
import re
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone

import pyarrow as pa
import pyarrow.compute as pc

from .calendar import ET, ET_NAME, Asset, Calendar, CalendarError
from .fetcher import Fetcher, NotStorable, last_complete
from .store import LAKE, Store
from .tables import TABLES
from .units import Unit, plan

LOOKAHEAD = 4  # dates fetched ahead of the one being answered (ThetaData allows 4 requests in flight)
SESSIONS = ("rth",)

MINUTE, SECOND = 60_000, 1000


class ReadError(ValueError):
    """A request that can't be answered as asked (a 400)."""


# ---------------------------------------------------------------- parameters

_INTERVAL = re.compile(r"^(\d+)(ms|s|m|h|d)$")


def parse_interval(v: str, *, tick: bool = False, day: bool = False) -> int | str:
    """'1m', '5m', '1s', '30s', ... as milliseconds; 'tick' and '1d' as themselves where allowed."""
    if tick and v == "tick":
        return "tick"
    if day and v == "1d":
        return "1d"
    m = _INTERVAL.match(v)
    if not m or m.group(2) == "d":
        raise ReadError(f"interval {v!r}: use tick, Ns or Nm" if tick else f"interval {v!r}: use Ns, Nm or 1d")
    n, u = int(m.group(1)), m.group(2)
    ms = n * {"ms": 1, "s": SECOND, "m": MINUTE, "h": 60 * MINUTE}[u]
    if ms <= 0:
        raise ReadError(f"interval {v!r} must be positive")
    return ms


def snapshot_base(ms: int) -> int:
    """The stored interval a snapshot interval is cut from: 1 minute for whole minutes dividing an hour, 1 second for
    whole seconds dividing a minute."""
    if ms % MINUTE == 0 and (60 * MINUTE) % ms == 0:
        return MINUTE
    if ms % SECOND == 0 and MINUTE % ms == 0:
        return SECOND
    raise ReadError(f"snapshot interval {ms} ms: use 1-60 s or 1-60 m dividing a minute or an hour")


def parse_time(v: str, name: str) -> time:
    try:
        t = time.fromisoformat(v)
    except ValueError:
        raise ReadError(f"{name} must be a time of day (HH:MM or HH:MM:SS, ET)") from None
    if t.tzinfo is not None:
        raise ReadError(f"{name} is ET wall-clock time; leave out the offset")
    return t


def check_session(v: str | None) -> None:
    if v not in (None, *SESSIONS):
        raise CalendarError(f"session {v!r}: only rth is served until other sessions' fetch windows are settled "
                            "(README: Open questions)")


# ---------------------------------------------------------------- reads

@dataclass
class TimeFilter:
    """Times of day, ET, on each trade date: one `at`, or a range (snapshots: start <= t <= end; events:
    start <= t < end). None: the whole session."""
    at: time | None = None
    start: time | None = None
    end: time | None = None

    def __post_init__(self):
        if self.at and (self.start or self.end):
            raise ReadError("give time, or start_time/end_time, not both")
        if self.start and self.end and self.end < self.start:
            raise ReadError("end_time is before start_time")

    def sql(self, d: date, col: str, event: bool) -> tuple[str, list]:
        inst = lambda t: datetime.combine(d, t, tzinfo=ET).astimezone(timezone.utc)
        if self.at:
            return f" AND {col} = ?", [inst(self.at)]
        out, params = "", []
        if self.start:
            out += f" AND {col} >= ?"
            params.append(inst(self.start))
        if self.end:
            out += f" AND {col} {'<' if event else '<='} ?"
            params.append(inst(self.end))
        return out, params


@dataclass
class ContractFilter:
    strike: float | None = None
    strike_min: float | None = None
    strike_max: float | None = None
    right: str | None = None

    def __post_init__(self):
        if self.right is not None:
            self.right = self.right.upper()[:1]
            if self.right not in ("C", "P"):
                raise ReadError("right must be C or P")

    def sql(self) -> tuple[str, list]:
        out, params = "", []
        for cond, v in (("strike = ?", self.strike), ("strike >= ?", self.strike_min),
                        ("strike <= ?", self.strike_max), ('"right" = ?', self.right)):
            if v is not None:
                out += f" AND {cond}"
                params.append(v)
        return out, params


@dataclass
class Read:
    """One answer: the dates it covers, the units each needs, and the query per date."""
    days: list[date]
    units: Callable[[date], list[Unit]]
    query: Callable[[object, date, list[Unit]], pa.Table]  # (cursor, date, that date's units)
    empty: Callable[[object], pa.Table] = field(default=None)  # the answer's shape with no rows


def _columns(table: str) -> list[str]:
    return [c for c in TABLES[table].names if c not in ("unit_id", "interval_ms")]


def _select(table: str) -> str:
    return ", ".join(f'"{c}"' for c in _columns(table))


def _order(table: str) -> str:
    return ", ".join(f'"{c}"' for c in TABLES[table].sort if c != "interval_ms")


def _et(t: pa.Table) -> pa.Table:
    """Time columns shown in ET (the instant doesn't change)."""
    for i, f in enumerate(t.schema):
        if pa.types.is_timestamp(f.type) and f.type.tz is not None:
            t = t.set_column(i, f.name, t.column(i).cast(pa.timestamp(f.type.unit, tz=ET_NAME)))
    return t


def _ids(units: list[Unit]) -> list[int]:
    return [u.id for u in units]


def nearest_expiration(fetcher: Fetcher, store: Store, root: str, d: date) -> date | None:
    """The first expiration on or after d in the date's quote list (fetched and stored if missing)."""
    listing = Unit("option_contracts", root, d, list_type="quote")
    fetcher.ensure([listing])
    with store.cursor() as cur:
        row = cur.execute(f"SELECT min(expiration) FROM {LAKE}.option_contracts WHERE unit_id = ? "
                          "AND expiration >= ?", [listing.id, d]).fetchone()
    return row[0] if row else None


CHAIN_KINDS = {"quote": "option_quote", "greeks": "option_greeks", "close": "option_close_greeks",
               "open_interest": "option_open_interest"}


def chain(cal: Calendar, fetcher: Fetcher, store: Store, *, root: str, start: date, end: date,
          expirations: list[date] | None, kind: str = "quote", interval: int | None = None,
          times: TimeFilter = TimeFilter(), contracts: ContractFilter = ContractFilter()) -> Read:
    """Whole chains (one or more expirations) per trade date. `interval` is for quote and greeks (default 1
    minute); close and open_interest are one row per contract and date."""
    root = root.upper()
    if kind not in CHAIN_KINDS:
        raise ReadError(f"kind must be one of {', '.join(CHAIN_KINDS)}")
    table = CHAIN_KINDS[kind]
    snapshots = table in ("option_quote", "option_greeks")
    if snapshots:
        interval = interval or MINUTE
        base = snapshot_base(interval)
    elif interval is not None:
        raise ReadError(f"{kind} has no interval")
    elif times.at or times.start or times.end:
        raise ReadError(f"{kind} is one row per contract and date; time filters don't apply")
    else:
        base = None
    if end < start:
        raise ReadError("end is before start")

    def exps(d: date) -> list[date]:
        if expirations:
            return [e for e in expirations if e >= d]
        e = nearest_expiration(fetcher, store, root, d)
        return [e] if e else []

    def units(d: date) -> list[Unit]:
        return [u for e in exps(d) for u in plan(cal, table, root, d, d, expiration=e, interval_ms=base)]

    def query(cur, d: date, us: list[Unit]) -> pa.Table:
        where, params = contracts.sql()
        tw, tp = times.sql(d, "ts", event=False)
        grid = f" AND epoch_ms(ts) % {interval} = 0" if snapshots and interval != base else ""
        return cur.execute(
            f"SELECT {_select(table)} FROM {LAKE}.{table} WHERE unit_id IN (SELECT unnest(?::BIGINT[])) "
            f"AND trade_date = ? AND session = 'rth'{where}{tw}{grid} ORDER BY {_order(table)}",
            [_ids(us), d, *params, *tp]).to_arrow_table()

    return Read(cal.trading_days(start, end), units, query, _empty(table))


QUOTE_KINDS = {"quote": ("option_quote", "option_quote_tick"), "greeks": ("option_greeks", None),
               "trade": (None, "option_trade_quote")}


def quotes(cal: Calendar, *, root: str, expiration: date, strike: float, right: str, start: date, end: date,
           kind: str = "quote", interval: int | str = MINUTE, times: TimeFilter = TimeFilter()) -> Read:
    """One contract over a range of trade dates. Ticks (`interval='tick'`) and 1-second data are fetched for the
    contract alone; minute data comes from the whole chain at 1 minute, which the next request will want."""
    root = root.upper()
    if kind not in QUOTE_KINDS:
        raise ReadError(f"kind must be one of {', '.join(QUOTE_KINDS)}")
    c = ContractFilter(strike=float(strike), right=right)
    interval_table, tick_table = QUOTE_KINDS[kind]
    if kind == "trade" and interval != "tick":
        raise ReadError("trades are ticks: interval=tick")
    if interval == "tick":
        if tick_table is None:
            raise ReadError(f"{kind} has no ticks")
        table, base, event = tick_table, None, True
    else:
        table, base, event = interval_table, snapshot_base(interval), False
    if end < start:
        raise ReadError("end is before start")
    per_contract = base is None or base < MINUTE

    def units(d: date) -> list[Unit]:
        if per_contract:
            return plan(cal, table, root, d, d, expiration=expiration, interval_ms=base, strike=c.strike,
                        right=c.right)
        return plan(cal, table, root, d, d, expiration=expiration, interval_ms=base)

    def query(cur, d: date, us: list[Unit]) -> pa.Table:
        where, params = c.sql()
        tw, tp = times.sql(d, "ts", event=event)
        grid = f" AND epoch_ms(ts) % {interval} = 0" if not event and interval != base else ""
        return cur.execute(
            f"SELECT {_select(table)} FROM {LAKE}.{table} WHERE unit_id IN (SELECT unnest(?::BIGINT[])) "
            f"AND trade_date = ? AND session = 'rth'{where}{tw}{grid} ORDER BY {_order(table)}",
            [_ids(us), d, *params, *tp]).to_arrow_table()

    days = [d for d in cal.trading_days(start, min(end, expiration))]
    return Read(days, units, query, _empty(table))


BAR_SCHEMA = pa.schema([("symbol", pa.string()), ("trade_date", pa.date32()), ("session", pa.string()),
                        ("bar_start", pa.timestamp("us", tz=ET_NAME)), ("bar_end", pa.timestamp("us", tz=ET_NAME)),
                        ("open", pa.float64()), ("high", pa.float64()), ("low", pa.float64()),
                        ("close", pa.float64()), ("source", pa.string())])

INDEXES = ("SPX",)


def bars(cal: Calendar, *, symbol: str, start: date, end: date, interval: int | str = MINUTE) -> Read:
    """Bars for an index, built from its 1-second levels (README: What it stores, index levels). Stocks come with
    Phase 5 (Alpaca)."""
    symbol = symbol.upper()
    if symbol not in INDEXES:
        raise ReadError(f"bars for {symbol}: only {', '.join(INDEXES)} so far (stocks come with Alpaca, Phase 5)")
    if interval != "1d" and (interval % SECOND):
        raise ReadError("index bars are whole seconds or 1d")
    if end < start:
        raise ReadError("end is before start")

    def units(d: date) -> list[Unit]:
        return [Unit("index_level", symbol, d, interval_ms=SECOND)]

    def query(cur, d: date, us: list[Unit]) -> pa.Table:
        rth = [s for s in cal.sessions(symbol, d, asset=Asset.INDEX) if s.name == "rth"][0]
        o = int(rth.start.timestamp() * 1000)
        c = int(rth.end.timestamp() * 1000)
        i = c - o if interval == "1d" else interval
        rows = cur.execute(
            f"SELECT (epoch_ms(ts) - ? - 1) // ? AS k, arg_min(price, ts), max(price), min(price), "
            f"arg_max(price, ts), string_agg(DISTINCT source, ', ') FROM {LAKE}.index_level "
            f"WHERE unit_id = ? AND trade_date = ? AND session = 'rth' AND ts > ? AND ts <= ? GROUP BY k ORDER BY k",
            [o, i, us[0].id, d, rth.start, rth.end]).fetchall()
        at = lambda ms: datetime.fromtimestamp(ms / 1000, tz=ET)
        cols = {n: [] for n in BAR_SCHEMA.names}
        for k, op, hi, lo, cl, src in rows:
            cols["symbol"].append(symbol)
            cols["trade_date"].append(d)
            cols["session"].append("rth")
            cols["bar_start"].append(at(o + k * i))
            cols["bar_end"].append(at(min(o + (k + 1) * i, c)))
            for n, v in (("open", op), ("high", hi), ("low", lo), ("close", cl), ("source", src)):
                cols[n].append(v)
        return pa.table(cols, schema=BAR_SCHEMA)

    return Read(cal.trading_days(start, end), units, query, lambda cur: BAR_SCHEMA.empty_table())


def _empty(table: str) -> Callable[[object], pa.Table]:
    def empty(cur) -> pa.Table:
        return _et(cur.execute(f"SELECT {_select(table)} FROM {LAKE}.{table} LIMIT 0").to_arrow_table())
    return empty


# ---------------------------------------------------------------- running

def check_complete(read: Read, now: datetime) -> None:
    limit = last_complete(now)
    late = [d for d in read.days if d > limit]
    if late:
        raise NotStorable(f"{late[0]} may still be incomplete; the last complete date is {limit} "
                          "(README: Open questions, when a date is complete)")


def run(read: Read, fetcher: Fetcher, store: Store, lookahead: int = LOOKAHEAD) -> Iterator[pa.Table]:
    """One Arrow table per trade date, in date order; days with no rows are skipped. Units for the next
    `lookahead` dates are fetched while a date is answered. Raises the first failure in date order."""
    check_complete(read, fetcher.now())

    def ready(d: date) -> list[Unit]:
        us = read.units(d)
        fetcher.ensure(us)
        return us

    with ThreadPoolExecutor(max_workers=max(1, lookahead), thread_name_prefix="read") as pool:
        pending = collections.deque()
        days = iter(read.days)
        for d in days:
            pending.append((d, pool.submit(ready, d)))
            if len(pending) >= max(1, lookahead):
                break
        try:
            while pending:
                d, fut = pending.popleft()
                us = fut.result()
                nxt = next(days, None)
                if nxt is not None:
                    pending.append((nxt, pool.submit(ready, nxt)))
                if not us:
                    continue
                with store.cursor() as cur:
                    t = read.query(cur, d, us)
                if t.num_rows:
                    yield _et(t)
        finally:
            for _, f in pending:
                f.cancel()


def schema(read: Read, store: Store) -> pa.Schema:
    with store.cursor() as cur:
        return read.empty(cur).schema
