"""SPX levels at 1 second end to end on the real store, through the service's fetcher: per date, one fetch then
answered from the store, the contract chosen, rows, first and last time, labels. On 2024-03-14 the 16:00 level is
compared with the stored session-close Greeks' underlying price.

Usage: uv run python spikes/index_levels.py
"""
import time
from datetime import date

from market_data.calendar_store import CalendarService
from market_data.config import load_settings
from market_data.fetcher import Fetcher
from market_data.store import LAKE, Store
from market_data.tables import ensure_tables
from market_data.theta_client import ThetaClient, connect_production
from market_data.thetadata import fetch_calendar_years
from market_data.units import Unit
from market_data.writer import check_labels

DATES = [date(2024, 3, 14), date(2024, 11, 29), date(2017, 1, 3), date(2016, 12, 30)]


def main():
    s = load_settings()
    theta = ThetaClient(lambda: connect_production(s.thetadata_api_key))
    store = Store(s)
    store.attach()
    try:
        ensure_tables(store)
        svc = CalendarService(store, lambda ys: fetch_calendar_years(theta, ys))
        svc.start(background=False)
        cal = svc.calendar
        f = Fetcher(store, lambda: svc.calendar, theta)
        for d in DATES:
            u = Unit("index_level", "SPX", d, interval_ms=1000)
            r0, t0 = theta.requests, time.perf_counter()
            first = f.ensure([u])
            r1, secs = theta.requests, time.perf_counter() - t0
            second = f.ensure([u])
            with store.cursor() as cur:
                n, lo, hi, src, sess = cur.execute(
                    f"SELECT count(*), min(ts), max(ts), string_agg(DISTINCT source, ','), "
                    f"string_agg(DISTINCT session, ',') FROM {LAKE}.index_level WHERE unit_id = ?", [u.id]).fetchone()
            lab = check_labels(store, cal, "index_level", d, d)["mismatched"] if n else "-"
            print(f"{d}: first {first} ({r1 - r0} requests, {secs:.1f} s), second {second} "
                  f"({theta.requests - r1} requests); {n} rows, {lo} .. {hi}, source {src}, sessions {sess}, "
                  f"label mismatches {lab}")
        d = DATES[0]
        with store.cursor() as cur:
            lvl = cur.execute(f"SELECT price FROM {LAKE}.index_level WHERE trade_date = ? AND root = 'SPX' "
                              "ORDER BY ts DESC LIMIT 1", [d]).fetchone()
            close = cur.execute(f"SELECT DISTINCT underlying_price FROM {LAKE}.option_close_greeks WHERE root = "
                                "'SPXW' AND trade_date = ? AND expiration = ?", [d, d]).fetchall()
        print(f"{d} 16:00 level {lvl}; session-close Greeks' underlying price(s) {close}")
        f.close()
    finally:
        theta.close()
        store.close()


if __name__ == "__main__":
    main()
