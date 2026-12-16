"""Fetching missing units from ThetaData and storing them (README: Fetch units, not queries; Build plan, Phase 3).

- A unit is fetched only if `coverage` doesn't have it, and two requests needing the same missing unit share one
  fetch (single flight).
- The ThetaData call covers the unit's window: regular hours from the calendar for the root, date and expiration
  (16:15 or 16:00, 13:00/13:15 on half days), since ThetaDataDx's own default is 09:30-16:00.
- NotFound is an empty answer and is stored as one, so it isn't asked again. Except near the newest complete date:
  there, before a NotFound is stored, a probe asks for the date's SPXW trade list (one call per date, remembered
  once it answers). If the probe finds nothing on a trading day too, ThetaData isn't serving the date yet and the
  fetch fails with `NotYetServed` (409) instead of storing an empty day for good. Seen 2026-12-15: every request
  for the previous day answered NotFound from 00:15 to at least 01:40 ET (README: Phase 3, date completeness).
- Big answers (ticks, trade-quotes, anything finer than a minute) are streamed: each chunk is converted, labelled
  and written to a temporary Parquet part as it arrives, then the parts go in with the coverage row in one
  transaction. A whole buffered answer can pass 100 MB for a single contract's ticks (README: Phase 3).
- Index levels (`index_level`) come from one option contract's Greeks: of the date's trade list for the index's
  option root (fetched and stored first if missing), the nearest expiration at its median traded strike, a call.
  Every listed contract carries the same underlying price each second (README: Phase 3), so the choice only needs
  a contract that's listed and quoted that day; `source` records it.
- A date that may still be incomplete isn't stored: yesterday is stored from 03:00 ET, before that only the day
  before. From the date-completeness monitor (README: Phase 3): for trade date 2026-12-14, regular-hours rows were
  all in by 16:20 ET, but ThetaData rewrote 1m quote values overnight (same rows, new values) and served nothing
  for the date 00:15-01:40 ET; at 02:30 ET it was final, unchanged through 12-16. 03:00 leaves margin past 02:30.
  One date's evidence.
"""
from __future__ import annotations

import logging
import shutil
import tempfile
import threading
from collections.abc import Callable, Iterable
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

from .calendar import ET, Asset, Calendar, CalendarError
from .ingest import continue_seq, convert, convert_index
from .store import LAKE, Store
from .tables import TABLES
from .theta_client import SLOTS, Priority, ThetaClient
from .units import Unit, split
from .writer import prepare, write_unit, write_unit_parts

log = logging.getLogger(__name__)

COMPLETE_AFTER = time(3, 0)  # see the module docstring
RECENT_DAYS = 7  # a NotFound for a date this close to the newest complete one is probed before it's stored
PROBE_ROOT = "SPXW"  # its trade list is never empty on a trading day
INDEX_SOURCES = {"SPX": "SPXW"}  # index -> the option root its levels come from


class NotStorable(Exception):
    """The unit's date may still be incomplete, so it can't be stored yet."""


class NotYetServed(NotStorable):
    """ThetaData answers NotFound for a whole recent trading day: it isn't serving the date yet. Try later."""


def last_complete(now: datetime) -> date:
    et = now.astimezone(ET)
    return et.date() - timedelta(days=1 if et.time() >= COMPLETE_AFTER else 2)


def streamed(unit: Unit) -> bool:
    """Whether a unit's answer is streamed rather than taken whole."""
    if unit.kind in ("option_quote_tick", "option_trade_quote"):
        return True
    return unit.kind in ("option_quote", "option_greeks", "option_ohlc") and unit.interval_ms < 60_000


def interval_str(ms: int) -> str:
    if ms % 60_000 == 0:
        return f"{ms // 60_000}m"
    if ms % 1000 == 0:
        return f"{ms // 1000}s"
    return f"{ms}ms"


def _hms(t: datetime) -> str:
    return t.astimezone(ET).strftime("%H:%M:%S")


def request_for(cal: Calendar, unit: Unit) -> tuple[str, tuple, dict]:
    """The ThetaDataDx call for a unit: (method, args, kwargs)."""
    if unit.kind == "option_contracts":
        return "option_list_contracts", (unit.list_type, unit.date), {"symbol": unit.root}
    kw: dict = {"date": unit.date}
    if unit.strike is not None:
        kw["strike"] = f"{unit.strike:g}"
        kw["right"] = unit.right
    if unit.kind != "option_open_interest":
        rth = [s for s in cal.sessions(unit.root, unit.date, unit.expiration, Asset.OPTION) if s.name == "rth"]
        if len(rth) != 1:
            raise CalendarError(f"{unit.key}: no regular session on {unit.date}")
        end = rth[0].end
        if unit.kind == "option_ohlc":
            # ThetaData's end_time takes in the bar starting then; a bar belongs where it starts, so the last bar
            # of the window starts one interval before its end (seen 2026-12-04: a 16:15 bar in a 16:15 window).
            end -= timedelta(milliseconds=unit.interval_ms)
        start = end if unit.kind == "option_close_greeks" else rth[0].start  # the close only
        kw["start_time"], kw["end_time"] = _hms(start), _hms(end)
    method = {
        "option_quote": "option_history_quote",
        "option_quote_tick": "option_history_quote",
        "option_trade_quote": "option_history_trade_quote",
        "option_greeks": "option_history_greeks_first_order",
        "option_close_greeks": "option_history_greeks_first_order",
        "option_ohlc": "option_history_ohlc",
        "option_open_interest": "option_history_open_interest",
    }[unit.kind]
    if unit.kind == "option_quote_tick":
        kw["interval"] = "tick"
    elif unit.kind == "option_close_greeks":
        kw["interval"] = "1m"  # 1s gives the same rows 50-300 times slower (README: Phase 3)
    elif unit.interval_ms is not None:
        kw["interval"] = interval_str(unit.interval_ms)
    return method, (unit.root, unit.expiration), kw


class Fetcher:
    def __init__(self, store: Store, calendar: Callable[[], Calendar | None], theta: ThetaClient,
                 now: Callable[[], datetime] | None = None, tmp_dir: Path | None = None):
        self.store = store
        # Streamed parts go beside the lake (same disk, git-ignored); left over only if the process dies mid-fetch.
        self.tmp_dir = Path(tmp_dir or store.data_path.parent / "tmp")
        self.calendar = calendar
        self.theta = theta
        self.now = now or (lambda: datetime.now(timezone.utc))
        self._lock = threading.Lock()
        self._inflight: dict[int, Future] = {}
        self._pool = ThreadPoolExecutor(max_workers=SLOTS, thread_name_prefix="fetch")
        self.fetched = 0
        self.shared = 0
        self._served: set[date] = set()  # recent dates the probe found served

    def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)

    def _cal(self) -> Calendar:
        cal = self.calendar()
        if cal is None:
            raise CalendarError("the calendar isn't loaded yet")
        return cal

    def ensure(self, units: Iterable[Unit], priority: Priority = Priority.INTERACTIVE) -> dict:
        """Fetch and store every unit that isn't covered; returns counts. Raises the first failure after the others
        finish (stored units stay stored)."""
        units = list(units)
        limit = last_complete(self.now())
        late = [u for u in units if u.date > limit]
        if late:
            raise NotStorable(f"{len(late)} unit(s) after {limit} may still be incomplete, e.g. {late[0].key}")
        covered, missing = split(self.store, units)
        futures = [self._pool.submit(self.fetch_one, u, priority) for u in missing]
        errors = []
        for f in futures:
            try:
                f.result()
            except Exception as e:
                errors.append(e)
        if errors:
            raise errors[0]
        return {"units": len(units), "covered": len(covered), "fetched": len(missing)}

    def fetch_one(self, unit: Unit, priority: Priority = Priority.INTERACTIVE) -> int:
        """Fetch and store one unit, or wait for the fetch already running for it. Returns its row count (or -1
        when it turned out to be covered already)."""
        with self._lock:
            running = self._inflight.get(unit.id)
            if running is None:
                mine = self._inflight[unit.id] = Future()
        if running is not None:
            self.shared += 1
            return running.result()
        try:
            n = self._fetch(unit, priority)
            mine.set_result(n)
            return n
        except BaseException as e:
            mine.set_exception(e)
            raise
        finally:
            with self._lock:
                self._inflight.pop(unit.id, None)

    def _fetch(self, unit: Unit, priority: Priority) -> int:
        if unit.date > last_complete(self.now()):
            raise NotStorable(f"{unit.key}: {unit.date} may still be incomplete")
        if split(self.store, [unit])[0]:
            return -1  # stored while this request waited
        cal = self._cal()
        if unit.kind == "index_level":
            n = self._fetch_index(cal, unit, priority)
            self.fetched += 1
            log.info("stored %s: %d row(s)", unit.key, n)
            return n
        method, args, kw = request_for(cal, unit)
        if streamed(unit):
            n = self._fetch_streamed(cal, unit, method, args, kw, priority)
        else:
            got = self.theta.call(method, *args, priority=priority, **kw)
            if got is None:
                self._check_served(cal, unit, priority)
            raw = None if got is None else got.to_polars()
            n = write_unit(self.store, cal, unit, convert(unit, raw))
        self.fetched += 1
        log.info("stored %s: %d row(s)", unit.key, n)
        return n

    def _check_served(self, cal: Calendar, unit: Unit, priority: Priority) -> None:
        """Before a NotFound is stored as empty: raise NotYetServed if ThetaData isn't serving the unit's date yet
        (module docstring). Only recent trading days are probed."""
        d = unit.date
        if d in self._served or not cal.is_trading(d) or d < last_complete(self.now()) - timedelta(days=RECENT_DAYS):
            return
        probe = unit.kind == "option_contracts" and unit.root == PROBE_ROOT and unit.list_type == "trade"
        got = None if probe else self.theta.call("option_list_contracts", "trade", d, symbol=PROBE_ROOT,
                                                 priority=priority)
        if got is None or got.to_polars().height == 0:
            raise NotYetServed(f"{unit.key}: ThetaData has nothing for {d} yet (it rebuilds the previous day "
                               "overnight); try again later")
        with self._lock:
            self._served.add(d)

    def _fetch_streamed(self, cal: Calendar, unit: Unit, method: str, args: tuple, kw: dict,
                        priority: Priority) -> int:
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        d = Path(tempfile.mkdtemp(prefix=f"unit-{unit.id & 0xFFFFFFFF:08x}-", dir=self.tmp_dir))
        parts: list[tuple[str, int, tuple]] = []  # (path, rows, first row's sort key)
        state = {"seq": {}}
        keys = TABLES[unit.kind].sort

        def reset():
            for p, _, _ in parts:
                Path(p).unlink(missing_ok=True)
            parts.clear()
            state["seq"] = {}

        def handler(chunk):
            raw = chunk.to_polars()
            if raw.height == 0:
                return
            df = prepare(cal, unit, continue_seq(convert(unit, raw), state["seq"]))
            if df.height == 0:
                return
            p = str(d / f"part-{len(parts):05d}.parquet")
            df.write_parquet(p)
            parts.append((p, df.height, df.select(keys).row(0)))

        try:
            found = self.theta.stream(method, *args, handler=handler, reset=reset, priority=priority, **kw)
            if not found:
                self._check_served(cal, unit, priority)
            if not found or not parts:
                return write_unit(self.store, cal, unit, convert(unit, None))
            log.info("%s: %d row(s) in %d chunk(s)", unit.key, sum(p[1] for p in parts), len(parts))
            return write_unit_parts(self.store, cal, unit, parts)
        finally:
            shutil.rmtree(d, ignore_errors=True)

    def _fetch_index(self, cal: Calendar, unit: Unit, priority: Priority) -> int:
        src = INDEX_SOURCES.get(unit.root)
        if src is None:
            raise ValueError(f"{unit.key}: no option root to build {unit.root} from (known: {sorted(INDEX_SOURCES)})")
        listing = Unit("option_contracts", src, unit.date, list_type="trade")
        self.fetch_one(listing, priority)
        with self.store.cursor() as cur:
            rows = cur.execute(f'SELECT DISTINCT expiration, strike FROM {LAKE}.option_contracts '
                               'WHERE unit_id = ? AND "date" = ? AND expiration >= ? ORDER BY 1, 2',
                               [listing.id, unit.date, unit.date]).fetchall()
        if not rows:
            return write_unit(self.store, cal, unit, convert(unit, None))
        exp = rows[0][0]
        strikes = [k for e, k in rows if e == exp]
        strike = strikes[len(strikes) // 2]
        rth = [s for s in cal.sessions(unit.root, unit.date, asset=Asset.INDEX) if s.name == "rth"]
        if len(rth) != 1:
            raise CalendarError(f"{unit.key}: no regular session on {unit.date}")
        got = self.theta.call("option_history_greeks_first_order", src, exp, date=unit.date, strike=f"{strike:g}",
                              right="C", interval=interval_str(unit.interval_ms), start_time=_hms(rth[0].start),
                              end_time=_hms(rth[0].end), priority=priority)
        if got is None:
            self._check_served(cal, unit, priority)
        source = f"{src} {exp.isoformat()} {strike:g} C"
        df = convert_index(unit, None if got is None else got.to_polars(), src, source)
        return write_unit(self.store, cal, unit, df)
