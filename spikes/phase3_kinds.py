"""Phase 3 kinds end to end on the real store, through the service's fetcher: each unit fetched once, then answered
from the store with no request, row counts and labels checked. Units already stored are answered from the store.

Usage: uv run python spikes/phase3_kinds.py
"""
import resource
import time
from datetime import date

from market_data.calendar_store import CalendarService
from market_data.config import load_settings
from market_data.fetcher import Fetcher
from market_data.store import LAKE, Store
from market_data.tables import TABLES, ensure_tables
from market_data.theta_client import ThetaClient, connect_production
from market_data.thetadata import fetch_calendar_years
from market_data.units import plan
from market_data.writer import check_labels

D = date(2024, 3, 14)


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
        cases = [
            ("contracts, trade list", plan(cal, "option_contracts", "SPXW", D, D, list_type="trade"), 5882),
            ("contracts, quote list", plan(cal, "option_contracts", "SPXW", D, D, list_type="quote"), 15598),
            ("Greeks, 0DTE chain, 1 minute",
             plan(cal, "option_greeks", "SPXW", D, D, expiration=D, interval_ms=60_000), 135_286),
            ("close Greeks, 0DTE (16:00)", plan(cal, "option_close_greeks", "SPXW", D, D, expiration=D), 346),
            ("close Greeks, next day (16:15)",
             plan(cal, "option_close_greeks", "SPXW", D, D, expiration=date(2024, 3, 15)), 812),
            # Streamed (probed whole on 2026-12-04: 1,379,066 ticks, about 121 MB buffered; 14,846 trades).
            ("quote ticks, 5145 C (streamed)",
             plan(cal, "option_quote_tick", "SPXW", D, D, expiration=D, strike=5145.0, right="C"), 1_379_066),
            ("trade-quotes, 5145 C (streamed)",
             plan(cal, "option_trade_quote", "SPXW", D, D, expiration=D, strike=5145.0, right="C"), 14_846),
        ]
        for name, units, want in cases:
            t = TABLES[units[0].kind]
            r0 = theta.requests
            t0 = time.perf_counter()
            first = f.ensure(units)
            secs = time.perf_counter() - t0
            r1 = theta.requests
            second = f.ensure(units)
            r2 = theta.requests
            with store.cursor() as cur:
                n = cur.execute(f"SELECT count(*) FROM {LAKE}.{t.name} WHERE unit_id = ?", [units[0].id]).fetchone()[0]
                extra = ""
                if t.name == "option_contracts":
                    e = cur.execute(f"SELECT count(DISTINCT expiration), min(expiration), max(expiration) "
                                    f"FROM {LAKE}.{t.name} WHERE unit_id = ?", [units[0].id]).fetchone()
                    extra = f"; expirations {e[0]} ({e[1]}..{e[2]})"
                else:
                    sess = cur.execute(f"SELECT session, count(*) FROM {LAKE}.{t.name} WHERE unit_id = ? "
                                       "GROUP BY 1 ORDER BY 1", [units[0].id]).fetchall()
                    extra = f"; sessions {sess}; label check {check_labels(store, cal, t.name, D, D)['mismatched']} " \
                            "mismatched"
            print(f"{name}: first {first} ({r1 - r0} request, {secs:.1f} s), second {second} ({r2 - r1} requests); "
                  f"stored {n}, want {want} -> {'MATCH' if n == want else 'MISMATCH'}{extra}; "
                  f"peak RSS so far {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024:.0f} MB")
        print("client:", theta.health())
        f.close()
    finally:
        theta.close()
        store.close()


if __name__ == "__main__":
    main()
