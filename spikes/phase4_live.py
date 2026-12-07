"""Phase 4 end to end against the running service and production, through md.py: a chain at one time (nearest
expiration), the same day again from the store, a 5-minute cut, one contract at 1 second, SPX bars checked
against the 1-second levels and the session-close snapshot, a job, and timings.

Usage: uv run market-data &  then  uv run python spikes/phase4_live.py
"""
import sys
import time
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).parents[1] / "client"))
import md  # noqa: E402


def timed(label, fn, *a, **k):
    t0 = time.perf_counter()
    out = fn(*a, **k)
    secs = time.perf_counter() - t0
    n = out.height if isinstance(out, pl.DataFrame) else ""
    print(f"{label}: {n} rows, {secs:.2f} s", flush=True)
    return out


def main():
    c = timed("chain 2024-03-14 12:00, nearest expiration", md.chain, "SPXW", "2024-03-14", "12:00")
    print("  expirations", c["expiration"].unique().to_list(), "ts", c["ts"].unique().to_list())
    timed("  same chain at 14:00 (from the store)", md.chain, "SPXW", "2024-03-14", "14:00")
    five = timed("chain 2024-03-14 at 5m, 5100-5200 calls", md.chain, "SPXW", "2024-03-14", interval="5m",
                 strike_min=5100, strike_max=5200, right="C")
    print("  first/last ts", five["ts"].min(), five["ts"].max(), "rows per contract",
          five.group_by("strike").len()["len"].unique().to_list())
    q = timed("5145 C at 1s, 12:00-12:01", md.quotes, "SPXW", "2024-03-14", 5145, "C", "2024-03-14",
              interval="1s", start_time="12:00", end_time="12:01")
    print("  ", q.select("ts", "bid", "ask").head(3).rows())
    b = timed("SPX 1m bars 2024-03-14", md.bars, "SPX", "2024-03-14")
    print("  first", b.row(0), "\n  last", b.row(-1))
    d = timed("SPX 1d bar 2024-03-14", md.bars, "SPX", "2024-03-14", interval="1d")
    print("  ", d.select("bar_start", "bar_end", "open", "high", "low", "close").rows())
    close = timed("close snapshot 2024-03-14", md.chain, "SPXW", "2024-03-14", kind="close")
    print("  underlying at close", close["underlying_price"].unique().to_list(), "== 1d close?",
          close["underlying_price"].unique().to_list() == [d["close"][0]])
    j = md.join_bars(b, md.chain("SPXW", "2024-03-14", strike_min=5145, strike_max=5145, right="C"))
    print("join: bars", b.height, "joined", j.height, "with a quote", j["bid"].is_not_null().sum())
    job = md.prefetch(("chain", {"root": "SPXW", "start": "2024-03-11", "end": "2024-03-15"}),
                      ("bars", {"symbol": "SPX", "start": "2024-03-11", "end": "2024-03-15"}))
    t0 = time.perf_counter()
    done = md.wait(job["id"], every=2)
    print(f"job: {done['state']} in {time.perf_counter() - t0:.1f} s, fetched {done['fetched']}, "
          f"covered {done['covered']}, errors {done['first_errors']}")
    w = timed("chain 2024-03-11..15 at 12:00 (stored)", md.chain, "SPXW", time="12:00", start="2024-03-11",
              end="2024-03-15")
    print("  per date", w.group_by("trade_date").agg(pl.len(), pl.col("expiration").first()).sort("trade_date")
          .rows())
    try:
        md.chain("SPXW", "2026-12-04")
    except md.MDError as e:
        print("today:", e)
    print("status:", md.status()["thetadata"])


if __name__ == "__main__":
    main()
