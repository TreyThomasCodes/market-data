"""Two ThetaDataDx logins on one account with long requests overlapping: each client fetches one SPXW contract's
quote ticks for a regular session (about 1.4M rows, several seconds) while the other is mid-request, three rounds.
Records each request's start, end, rows or exception. Follows spikes/session_limit.py.

Run only between other production logins' work. Usage: uv run python spikes/session_overlap.py
"""
import threading
import time
from datetime import date, datetime, timezone

from market_data.config import load_settings
from market_data.theta_client import connect_production

KEY = load_settings().thetadata_api_key
D = date(2024, 3, 14)


def t():
    return datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def ticks(name, md, rnd, strike):
    t0 = time.perf_counter()
    try:
        n = 0
        b = md.option_history_quote_builder("SPXW", D).date(D).strike(strike).right("C").interval("tick") \
            .start_time("09:30:00").end_time("16:00:00")
        rows = []
        b.stream(lambda chunk: rows.append(len(chunk.to_polars())))
        out = f"ok ({sum(rows):,} rows, {len(rows)} chunks)"
    except Exception as e:
        out = f"{type(e).__module__}.{type(e).__name__}: {str(e)[:300]}"
    print(f"{t()} {name} round {rnd} ({time.perf_counter() - t0:.1f} s): {out}", flush=True)


def main():
    a, b = connect_production(KEY), connect_production(KEY)
    print(f"{t()} A and B logged in", flush=True)
    for rnd in range(1, 4):
        ta = threading.Thread(target=ticks, args=("A", a.market_data, rnd, "5145"))
        tb = threading.Thread(target=ticks, args=("B", b.market_data, rnd, "5150"))
        ta.start()
        time.sleep(1.0)  # B starts while A is mid-stream
        tb.start()
        ta.join()
        tb.join()
    a.close()
    b.close()


if __name__ == "__main__":
    main()
