"""Where a streamed fetch's memory goes: one contract's quote ticks for 2024-03-14 (1,379,066 rows), or the 0DTE
chain at 1 second, fetched through the
service's fetcher into a scratch lake (its own catalog database and data directory, dropped afterwards), with the
process's peak memory after each stage. The parts are kept until the write so the write can be measured alone.

Usage: uv run python spikes/stream_memory.py [--ticks | --chain-1s] [--keep-parts] [duckdb SET statements, e.g. "SET threads=2"]...
"""
import dataclasses
import resource
import shutil
import sys
import time
import uuid
from datetime import date
from pathlib import Path

import psycopg

from market_data import fetcher as fetcher_mod
from market_data.calendar_store import CalendarService
from market_data.config import load_settings
from market_data.fetcher import Fetcher
from market_data.store import Store
from market_data.tables import ensure_tables
from market_data.theta_client import ThetaClient, connect_production
from market_data.thetadata import fetch_calendar_years
from market_data.units import Unit

D = date(2024, 3, 14)
UNITS = {
    "ticks": Unit("option_quote_tick", "SPXW", D, expiration=D, strike=5145.0, right="C"),
    "chain-1s": Unit("option_quote", "SPXW", D, expiration=D, interval_ms=1000),  # 346 contracts x 23,401 seconds
}


def peak() -> str:
    return f"{resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024:.0f} MB"


def conn(s, db):
    return psycopg.connect(host=s.catalog_host, port=s.catalog_port, user=s.catalog_user,
                           password=s.catalog_password.reveal(), dbname=db, autocommit=True)


def main(sets: list[str], which: str, keep: Path | None):
    base = load_settings()
    db = f"md_spike_{uuid.uuid4().hex[:12]}"
    root = Path("data/spikes/streaming") / db
    with conn(base, base.catalog_db) as c:
        c.execute(f"CREATE DATABASE {db}")
    s = dataclasses.replace(base, catalog_db=db, data_dir=root)
    theta = ThetaClient(lambda: connect_production(base.thetadata_api_key))
    store = Store(s)
    try:
        store.attach()
        ensure_tables(store)
        with store.cursor() as cur:
            for q in sets:
                cur.execute(q)
                print("applied:", q)
        svc = CalendarService(store, lambda ys: fetch_calendar_years(theta, ys))
        svc.start(background=False)
        print(f"scratch lake, calendar, login: peak {peak()}")

        # Time the stream and the write apart: wrap the writer the fetcher calls.
        real = fetcher_mod.write_unit_parts
        stages = {}

        def timed(*a, **k):
            stages["stream"], stages["stream_peak"] = time.perf_counter() - t0, peak()
            paths = [p[0] for p in a[3]]
            n_parts = len(paths)
            size = sum(Path(p).stat().st_size for p in paths) / 2**20
            print(f"streamed: {n_parts} parts, {size:.0f} MB of Parquet, {stages['stream']:.1f} s, peak {peak()}")
            if keep:
                keep.mkdir(parents=True, exist_ok=True)
                for p in paths:
                    shutil.copy(p, keep)
                print(f"parts kept in {keep}")
                return sum(p[1] for p in a[3])  # nothing written: the scratch lake goes anyway
            t1 = time.perf_counter()
            out = real(*a, **k)
            print(f"written: {out} rows, {time.perf_counter() - t1:.1f} s, peak {peak()}")
            return out

        fetcher_mod.write_unit_parts = timed
        f = Fetcher(store, lambda: svc.calendar, theta)
        t0 = time.perf_counter()
        print(f.ensure([UNITS[which]]))
        f.close()
    finally:
        theta.close()
        store.close()
        with conn(base, base.catalog_db) as c:
            c.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    args = sys.argv[1:]
    which = next((a[2:] for a in args if a[2:] in UNITS), "ticks")
    keep = Path(f"data/spikes/streaming/parts-{which}") if "--keep-parts" in args else None
    main([a for a in args if not a.startswith("--")], which, keep)
