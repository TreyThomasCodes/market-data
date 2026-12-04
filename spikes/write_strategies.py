"""Ways to write a streamed unit's Parquet parts into DuckLake under a DuckDB memory limit, on parts kept by
`stream_memory.py --keep-parts` (the 0DTE SPXW chain at 1 second for 2024-03-14: 8,096,746 rows in 1,038 parts).
Each strategy runs in its own process against its own scratch lake; reports whether it finished, its time, the
process's peak memory and the data files written.

Usage: uv run python spikes/write_strategies.py [memory limit, default 512MB] [strategy]...
"""
import dataclasses
import glob
import json
import resource
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

import psycopg

from market_data.config import load_settings
from market_data.store import LAKE, Store
from market_data.tables import TABLES, ensure_tables

PARTS = sorted(glob.glob("data/spikes/streaming/parts-chain-1s/*.parquet"))
T = TABLES["option_quote"]
COLS = ", ".join(f'"{c}"' for c in T.names)
KEYS = ", ".join(f'"{c}"' for c in T.sort)
STRATEGIES = ["order-by", "no-order", "unordered-pio-off", "batches-1m", "batches-250k", "order-by@64MB",
              "no-order@64MB", "order-by@16MB"]


def conn(s, db):
    return psycopg.connect(host=s.catalog_host, port=s.catalog_port, user=s.catalog_user,
                           password=s.catalog_password.reveal(), dbname=db, autocommit=True)


def batches(cur, size: int) -> list[list[str]]:
    """Parts in sort order of their first row (each part holds one contract, time-ascending), cut into batches of
    about `size` rows."""
    firsts = cur.execute(f"SELECT filename, min(({KEYS})), count(*) FROM read_parquet(?, filename=true) GROUP BY 1",
                         [PARTS]).fetchall()
    out, cur_b, n = [], [], 0
    for f, _, rows in sorted(firsts, key=lambda r: r[1]):
        cur_b.append(f)
        n += rows
        if n >= size:
            out.append(cur_b)
            cur_b, n = [], 0
    return out + ([cur_b] if cur_b else [])


def one(strategy: str, limit: str) -> dict:
    base = load_settings()
    db = f"md_spike_{uuid.uuid4().hex[:12]}"
    root = Path("data/spikes/streaming") / db
    with conn(base, base.catalog_db) as c:
        c.execute(f"CREATE DATABASE {db}")
    store = Store(dataclasses.replace(base, catalog_db=db, data_dir=root))
    out = {"strategy": strategy, "limit": limit}
    name = strategy
    try:
        store.attach()
        ensure_tables(store)
        strategy, _, tfs = strategy.partition("@")
        with store.cursor() as cur:
            if tfs:  # DuckLake's target data file size (default 512MB)
                cur.execute(f"CALL {LAKE}.set_option('target_file_size', '{tfs}')")
            cur.execute(f"SET memory_limit='{limit}'")
            t0 = time.perf_counter()
            try:
                cur.execute("BEGIN")
                if strategy == "order-by":
                    cur.execute(f"INSERT INTO {LAKE}.{T.name} BY NAME SELECT {COLS} FROM read_parquet(?) ORDER BY {KEYS}",
                                [PARTS])
                elif strategy == "no-order":
                    cur.execute(f"INSERT INTO {LAKE}.{T.name} BY NAME SELECT {COLS} FROM read_parquet(?)", [PARTS])
                elif strategy == "unordered-pio-off":
                    cur.execute("SET preserve_insertion_order=false")
                    cur.execute(f"INSERT INTO {LAKE}.{T.name} BY NAME SELECT {COLS} FROM read_parquet(?)", [PARTS])
                else:
                    size = {"batches-1m": 1_000_000, "batches-250k": 250_000}[strategy]
                    bs = batches(cur, size)
                    out["batches"] = len(bs)
                    for b in bs:
                        cur.execute(f"INSERT INTO {LAKE}.{T.name} BY NAME SELECT {COLS} FROM read_parquet(?)", [b])
                cur.execute("COMMIT")
                out["ok"] = True
            except Exception as e:
                cur.execute("ROLLBACK")
                out["ok"], out["error"] = False, f"{type(e).__name__}: {str(e).splitlines()[0][:120]}"
            out["secs"] = round(time.perf_counter() - t0, 1)
            if out["ok"]:
                out["rows"] = cur.execute(f"SELECT count(*) FROM {LAKE}.{T.name}").fetchone()[0]
                files = cur.execute(f"SELECT count(*) FROM ducklake_list_files('{LAKE}', '{T.name}')").fetchone()[0]
                out["data_files"] = files
                # How well strike stats prune: files whose strike range overlaps another file's (0 when each
                # file holds its own run of strikes).
                files = [r[0] for r in cur.execute(
                    f"SELECT data_file FROM ducklake_list_files('{LAKE}', '{T.name}')").fetchall()]
                rng = cur.execute("SELECT min(strike), max(strike) FROM read_parquet(?, filename=true) "
                                  "GROUP BY filename", [files]).fetchall()
                rng.sort()
                out["files_overlapping_next"] = sum(1 for a, b in zip(rng, rng[1:]) if b[0] < a[1])
                out["mean_file_mb"] = round(cur.execute(
                    f"SELECT avg(data_file_size_bytes) / 2^20 FROM ducklake_list_files('{LAKE}', '{T.name}')"
                ).fetchone()[0], 1)
        out["peak_mb"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024)
    finally:
        store.close()
        with conn(base, base.catalog_db) as c:
            c.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
        shutil.rmtree(root, ignore_errors=True)
    return out


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "--one":
        print(json.dumps(one(sys.argv[2], sys.argv[3])))
        sys.exit()
    limit = sys.argv[1] if len(sys.argv) > 1 else "512MB"
    for s in sys.argv[2:] or STRATEGIES:
        r = subprocess.run([sys.executable, __file__, "--one", s, limit], capture_output=True, text=True)
        line = r.stdout.strip().splitlines()[-1] if r.stdout.strip() else f'{{"strategy": "{s}", "crashed": {json.dumps(r.stderr[-300:])}}}'
        print(line, flush=True)
