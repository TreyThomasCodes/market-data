"""When a second login ends a session mid-stream, ThetaDataDx restarts the request "from chunk zero". Does the stream
handler then get chunks it already had? Client A streams one SPXW contract's regular-session quote ticks (169
chunks, 1,379,066 rows when alone; the handler sleeps a little per chunk so the stream is still going); after
`at` chunks, client B logs in and makes a small request. Every chunk A's handler gets is fingerprinted (rows, contract,
first and last ms_of_day): a re-delivery shows as repeated fingerprints, time going back to the open, and too many rows.
A control run has no second client. Follows spikes/session_limit.py and session_overlap.py.

A short stream may be fully sent before the second login lands, so `--long` streams the whole 0DTE chain at 1
second instead (1,038 chunks, 8,096,746 rows, about 170 s of the server producing), interrupted at chunk 100.

Run only between other production logins' work. Usage: uv run python spikes/session_restart.py [--long]
"""
import threading
import time
from collections import Counter
from datetime import date, datetime, timezone

from market_data.config import load_settings
from market_data.theta_client import connect_production

KEY = load_settings().thetadata_api_key
D = date(2024, 3, 14)
WANT_ROWS, WANT_CHUNKS = 1_379_066, 169
PAUSE = 0.03  # seconds per chunk in the handler: about 5 s of handling, so the stream outlives the interruption


def t():
    return datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def run(label, interrupt_at, long=False):
    a = connect_production(KEY)
    prints, reached = [], threading.Event()

    def handler(chunk):
        df = chunk.to_polars()
        prints.append((df.height, float(df["strike"][0]), str(df["right"][0]), int(df["ms_of_day"].min()),
                       int(df["ms_of_day"].max())))
        if interrupt_at and len(prints) == interrupt_at:
            reached.set()
        if not long:
            time.sleep(PAUSE)

    def interrupt():
        if not reached.wait(600):  # the 1-second chain takes about two minutes before its first chunk
            print(f"{t()}   never reached chunk {interrupt_at}")
            return
        b = connect_production(KEY)
        n = len(b.market_data.calendar_year("2024", timeout_ms=30_000))
        print(f"{t()}   B logged in and asked ({n} rows) when A had {len(prints)} chunk(s)", flush=True)
        b.close()

    side = threading.Thread(target=interrupt) if interrupt_at else None
    if side:
        side.start()
    t0 = time.perf_counter()
    err = None
    try:
        b = a.market_data.option_history_quote_builder("SPXW", D).date(D)
        b = b.interval("1s") if long else b.strike("5145").right("C").interval("tick")
        b.start_time("09:30:00").end_time("16:00:00").stream(handler)
    except Exception as e:
        err = f"{type(e).__name__}: {str(e)[:200]}"
    secs = time.perf_counter() - t0
    if side:
        side.join()
    a.close()
    want_rows, want_chunks = (8_096_746, 1_038) if long else (WANT_ROWS, WANT_CHUNKS)
    rows = sum(p[0] for p in prints)
    repeated = sum(n - 1 for n in Counter(prints).values() if n > 1)
    # time went backwards: within one contract's run of chunks (a chain sends contract after contract, each from the
    # open, so only a short stream can use this; for the chain, repeats and the row count tell)
    backs = [] if long else [i for i in range(1, len(prints)) if prints[i][3] < prints[i - 1][4]]
    print(f"{t()} {label}: {len(prints)} chunks (alone {want_chunks}), {rows:,} rows (alone {want_rows:,}), "
          f"{repeated} repeated chunk(s), time went back at chunk(s) {backs[:5]}, {secs:.1f} s, error {err}",
          flush=True)
    return rows == want_rows and not repeated and not backs and err is None


if __name__ == "__main__":
    import sys
    if "--long" in sys.argv:
        print("clean:", run("chain at 1 s, second login at chunk 100", 100, long=True))
        sys.exit()
    results = {"control (no second login)": run("control (no second login)", None)}
    for at in (30, 100, 30):
        name = f"second login at chunk {at}"
        results[name] = run(name, at)
    print("clean:", results)
