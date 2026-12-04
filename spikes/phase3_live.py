"""Phase 3's first production checks, through the service's own client, conversions and fetcher.

1. One small answer of each kind: the to_polars() schema ThetaDataDx gives, and whether `ingest.convert` takes it
   (the conversions were written from its type stubs).
2. The Phase 3 done-check on the real store: the SPXW 0DTE chain for 2024-03-14 at 1 minute fetched once, answered
   from the store the second time, 135,286 rows as probed on 2026-11-21, labels consistent.

One login (production), one request at a time. Usage: uv run python spikes/phase3_live.py
"""
import time
from datetime import date

import polars as pl

from market_data.calendar_store import CalendarService
from market_data.config import load_settings
from market_data.fetcher import Fetcher, request_for
from market_data.ingest import convert
from market_data.store import LAKE, Store
from market_data.tables import ensure_tables
from market_data.theta_client import ThetaClient, connect_production
from market_data.thetadata import fetch_calendar_years
from market_data.units import Unit, plan
from market_data.writer import check_labels, prepare

D = date(2024, 3, 14)
NEXT = date(2024, 3, 15)


def main():
    s = load_settings()
    theta = ThetaClient(lambda: connect_production(s.thetadata_api_key))
    store = Store(s)
    store.attach()
    try:
        ensure_tables(store)
        cal_svc = CalendarService(store, lambda ys: fetch_calendar_years(theta, ys))
        cal_svc.start(background=False)
        cal = cal_svc.calendar
        print("calendar:", cal_svc.health())

        print("\n== 1. one answer of each kind")
        cases = [
            Unit("option_quote", "SPXW", D, expiration=D, interval_ms=60_000),
            Unit("option_greeks", "SPXW", D, expiration=D, interval_ms=60_000),
            Unit("option_ohlc", "SPXW", D, expiration=NEXT, interval_ms=900_000),
            Unit("option_open_interest", "SPXW", D, expiration=NEXT),
            Unit("option_contracts", "SPXW", D, list_type="trade"),
            Unit("option_trade_quote", "SPXW", D, expiration=D, strike=5145.0, right="C"),
            Unit("option_quote_tick", "SPXW", D, expiration=D, strike=5145.0, right="C"),
        ]
        for u in cases:
            method, args, kw = request_for(cal, u)
            t = time.perf_counter()
            got = theta.call(method, *args, **kw)
            secs = time.perf_counter() - t
            raw = None if got is None else got.to_polars()
            print(f"\n-- {u.kind}: {method}{args} {kw}  ({secs:.1f} s)")
            if raw is None:
                print("   NotFound")
                continue
            print(f"   rows {raw.height}; schema {dict(raw.schema)}")
            print("   first row:", raw.head(1).to_dicts())
            for c in ("right", "strike"):
                if c in raw.columns:
                    vals = raw[c].unique().sort()
                    print(f"   {c}: {vals.len()} distinct, e.g. {vals.head(4).to_list()} .. {vals.tail(2).to_list()}")
            if "ms_of_day" in raw.columns:
                print(f"   ms_of_day {raw['ms_of_day'].min()} .. {raw['ms_of_day'].max()}; rows at 16:00:00:",
                      raw.filter(pl.col("ms_of_day") == 57_600_000).height)
            try:
                df = prepare(cal, u, convert(u, raw))
                print(f"   converted and labelled: {df.height} rows; sessions",
                      df.group_by("session").len().sort("session").rows() if "session" in df.columns else "-")
            except Exception as e:
                print(f"   CONVERSION FAILED: {type(e).__name__}: {e}")

        print("\n== 2. done-check on the real store")
        f = Fetcher(store, lambda: cal_svc.calendar, theta)
        units = plan(cal, "option_quote", "SPXW", D, D, expiration=D, interval_ms=60_000)
        before = theta.requests
        print("first: ", f.ensure(units), "requests", theta.requests - before)
        before = theta.requests
        print("second:", f.ensure(units), "requests", theta.requests - before)
        with store.cursor() as cur:
            n = cur.execute(f"SELECT count(*) FROM {LAKE}.option_quote WHERE unit_id = ?", [units[0].id]).fetchone()[0]
            cov = cur.execute(f"SELECT n_rows, fetched_at FROM {LAKE}.coverage WHERE unit_id = ?",
                              [units[0].id]).fetchone()
            sess = cur.execute(f"SELECT session, count(*) FROM {LAKE}.option_quote WHERE unit_id = ? GROUP BY 1 "
                               "ORDER BY 1", [units[0].id]).fetchall()
        print(f"stored rows {n}, coverage {cov}, want 135286 -> {'MATCH' if n == 135_286 else 'MISMATCH'}")
        print("sessions:", sess)
        print("label check:", check_labels(store, cal, "option_quote", D, D))
        print("client:", theta.health())
        f.close()
    finally:
        theta.close()
        store.close()


if __name__ == "__main__":
    main()
