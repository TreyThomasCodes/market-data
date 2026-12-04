"""md.py against the app served by uvicorn on a real socket (fake ThetaData): frames come back with their columns
and ET times, errors raise with the service's message, a stream cut off mid-way raises, and small answers on a
kept-alive connection don't wait on the delayed-ACK timer (README: Why DuckLake, two traps)."""
import importlib
import socket
import statistics
import sys
import threading
import time as clock
from datetime import date, time
from pathlib import Path

import polars as pl
import pytest
import thetadatadx as tdx
import uvicorn

from market_data.app import create_app
from market_data.theta_client import ThetaClient

from conftest import fake_fetch
from test_fetcher import FakeClient
from test_reads import D, D2, FakeMD, et

sys.path.insert(0, str(Path(__file__).parents[1] / "client"))
import md  # noqa: E402


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def served(settings, monkeypatch):
    def serve(fake):
        theta = ThetaClient(lambda: FakeClient(fake), errors=tdx, sleep=lambda s: None)
        port = free_port()
        server = uvicorn.Server(uvicorn.Config(create_app(settings, calendar_fetch=fake_fetch(), theta=theta),
                                               host="127.0.0.1", port=port, log_config=None))
        t = threading.Thread(target=server.run, daemon=True)
        t.start()
        while not server.started:
            clock.sleep(0.02)
        monkeypatch.setattr(md, "URL", f"http://127.0.0.1:{port}")
        servers.append((server, t))
    servers = []
    yield serve
    for server, t in servers:
        server.should_exit = True
        t.join(10)


def test_md_answers_frames(served):
    served(FakeMD())
    df = md.chain("SPXW", "2024-03-14", "12:00")
    assert df.height == 4 and df["ts"].dtype == pl.Datetime("us", "America/New_York")
    assert set(df["ts"]) == {et(time(12))}
    days = list(md.chain("SPXW", start="2024-03-14", end="2024-03-15", stream=True))
    assert pl.concat(days)["trade_date"].unique().sort().to_list() == [D, D2]
    empty = md.chain("SPXW", "2024-03-14", strike_min=9999)
    assert empty.height == 0 and "bid" in empty.columns
    b = md.bars("SPX", "2024-03-14", interval="30m")
    snaps = md.chain("SPXW", "2024-03-14", interval="30m", strike_min=5150, right="C")
    j = md.join_bars(b, snaps)
    assert j.height == 13 and j.filter(pl.col("bar_end") == et(time(10)))["bid"].to_list() == [36000.0]
    assert md.calendar("SPXW", "2024-03-14")["session"].to_list() == ["gth", "rth", "curb"]


def test_md_raises_the_service_error(served):
    served(FakeMD())
    with pytest.raises(md.MDError) as e:
        md.chain("SPXW", "2026-12-04")
    assert e.value.status == 409 and "incomplete" in e.value.message


def test_md_raises_on_a_stream_cut_off(served):
    served(FakeMD(fail_on=D2))
    with pytest.raises(md.MDError, match="cut off"):
        md.chain("SPXW", start="2024-03-14", end="2024-03-18", expiration="2024-03-15")


def test_small_answers_skip_the_delayed_ack_wait(served):
    """Kept-alive requests for a small answer the service has in memory (the calendar), so the store's own 15-30 ms
    per lookup doesn't hide it: the median must be well under the 40 ms delayed-ACK timer."""
    import http.client
    served(FakeMD())
    host, port = md.URL.removeprefix("http://").split(":")
    c = http.client.HTTPConnection(host, int(port))
    took = []
    for _ in range(30):
        t0 = clock.perf_counter()
        c.request("GET", "/calendar?root=SPXW&start=2024-03-14")
        r = c.getresponse()
        r.read()
        took.append(clock.perf_counter() - t0)
        assert r.status == 200
    c.close()
    assert statistics.median(took) < 0.01, f"median {statistics.median(took) * 1000:.1f} ms"


def test_md_prefetch_and_wait(served):
    served(FakeMD())
    j = md.prefetch(("chain", {"root": "SPXW", "start": date(2024, 3, 14), "end": "2024-03-15"}))
    done = md.wait(j["id"], every=0.1, progress=False)
    assert done["state"] == "done" and done["fetched"] == 2
    with pytest.raises(md.MDError) as e:
        md.prefetch(("chain", {"root": "SPXW", "date": "2026-12-04"}))
    assert e.value.status == 409
    with pytest.raises(md.MDError) as e:
        md.job(12345)
    assert e.value.status == 404
