"""Does a second ThetaDataDx login on the same account end the first session? Two production clients, each making
a small request (calendar_year), interleaved; every result or exception is recorded with its type and message. Then
the same through the service's ThetaClient wrapper, to see whether it recovers after another login or fails.

Run only between other production logins' work (the date-completeness monitor's checks): this is a second login.

Usage: uv run python spikes/session_limit.py
"""
import time
from datetime import datetime, timezone

from market_data.config import load_settings
from market_data.theta_client import ThetaClient, connect_production

KEY = load_settings().thetadata_api_key


def t() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def ask(name, market_data, year="2024"):
    t0 = time.perf_counter()
    try:
        n = len(market_data.calendar_year(year, timeout_ms=30_000))
        out = f"ok ({n} rows)"
    except Exception as e:
        out = f"{type(e).__module__}.{type(e).__name__}: {str(e)[:300]}"
    print(f"{t()} {name}: {out} [{time.perf_counter() - t0:.2f} s]", flush=True)
    return out.startswith("ok")


def raw():
    print("== raw ThetaDataDx clients")
    a = connect_production(KEY)
    print(f"{t()} A logged in")
    ask("A first", a.market_data)
    b = connect_production(KEY)
    print(f"{t()} B logged in")
    ask("B first", b.market_data)
    ask("A after B's login", a.market_data)
    ask("B again", b.market_data)
    time.sleep(5)
    ask("A 5 s later", a.market_data)
    ask("B 5 s later", b.market_data)
    for c in (a, b):
        try:
            c.close()
        except Exception as e:
            print("close:", type(e).__name__, e)


def wrapped():
    print("== the service's ThetaClient, then another login")
    svc = ThetaClient(lambda: connect_production(KEY))
    try:
        got = svc.call("calendar_year", "2024", timeout_ms=30_000)
        print(f"{t()} service first: ok ({len(got)} rows)")
        other = connect_production(KEY)
        print(f"{t()} another client logged in")
        ask("other", other.market_data)
        t0 = time.perf_counter()
        try:
            got = svc.call("calendar_year", "2023", timeout_ms=30_000)
            print(f"{t()} service after the other login: ok ({len(got)} rows) [{time.perf_counter() - t0:.2f} s]")
        except Exception as e:
            print(f"{t()} service after the other login: {type(e).__module__}.{type(e).__name__}: {str(e)[:300]} "
                  f"[{time.perf_counter() - t0:.2f} s]")
        print(f"{t()} service health: {svc.health()}")
        ask("other again", other.market_data)
        other.close()
    finally:
        svc.close()


if __name__ == "__main__":
    raw()
    wrapped()
