"""Phase 4's typed calls, through the app against a fake ThetaData: what's fetched, what's cut from it, the shape and
times of the Arrow answer, and the error statuses."""
from datetime import date, datetime, time, timedelta

import polars as pl
import pyarrow as pa
import pyarrow.ipc as ipc
import pytest
import thetadatadx as tdx
from starlette.testclient import TestClient

from market_data.app import create_app
from market_data.calendar import ET, ET_NAME
from market_data.theta_client import ThetaClient

from conftest import fake_fetch
from test_fetcher import FakeClient, Result, ms

D = date(2024, 3, 14)
TODAY = datetime.now(ET).date().isoformat()  # never complete yet
D2 = date(2024, 3, 15)
HALF = date(2024, 11, 29)
STRIKES = (5100.0, 5150.0)


def di(d: date) -> int:
    return int(d.strftime("%Y%m%d"))


def grid(d, exp, strikes, rights, start: time, end: time, step: int) -> pl.DataFrame:
    """ThetaDataDx-shaped quotes: a row every `step` ms from start to end for each contract; bid = seconds of day,
    so a row's time can be read back from its price."""
    t = list(range(ms(start), ms(end) + 1, step))
    rows = [(x, di(d), di(exp), k, r) for k in strikes for r in rights for x in t]
    df = pl.DataFrame(rows, orient="row", schema={"ms_of_day": pl.Int32, "date": pl.Int32, "expiration": pl.Int32,
                                                  "strike": pl.Float64, "right": pl.String})
    return df.with_columns(bid_size=pl.lit(10, pl.Int32), bid_exchange=pl.lit(5),
                           bid=(pl.col("ms_of_day") / 1000).cast(pl.Float64), bid_condition=pl.lit(50),
                           ask_size=pl.lit(12, pl.Int32), ask_exchange=pl.lit(5), ask=pl.lit(1.1),
                           ask_condition=pl.lit(50))


STEP = {"1m": 60_000, "1s": 1000, "tick": 60_000}


class Builder:
    def __init__(self, fn, args):
        self.fn, self.args, self.kw = fn, args, {}

    def __getattr__(self, name):
        def setter(v):
            self.kw[name] = v
            return self
        return setter

    def stream(self, handler):
        df = self.fn(*self.args, **self.kw).to_polars()
        for i in range(0, df.height, 1000):
            handler(Result(df.slice(i, 1000)))


class FakeMD:
    def __init__(self, fail_on: date | None = None):
        self.calls = []
        self.fail_on = fail_on

    def option_history_quote(self, root, exp, **kw):
        self.calls.append(("quote", root, exp, kw.get("date"), kw.get("interval"), kw.get("strike")))
        d = kw["date"]
        if d == self.fail_on:
            return Result(grid(d, exp, STRIKES, ("X",), time(9, 30), time(9, 31), 60_000))  # a right ingest refuses
        strikes = (float(kw["strike"]),) if "strike" in kw else STRIKES
        rights = (kw["right"],) if "right" in kw else ("C", "P")
        return Result(grid(d, exp, strikes, rights, time.fromisoformat(kw["start_time"]),
                           time.fromisoformat(kw["end_time"]), STEP[kw["interval"]]))

    def option_history_quote_builder(self, root, exp):
        return Builder(self.option_history_quote, (root, exp))

    def option_list_contracts(self, list_type, d, symbol):
        self.calls.append(("list", list_type, d))
        exps = [di(d)] * 2 + [di(d + timedelta(1))] * 2 + [di(d - timedelta(1))]  # one already expired
        return Result(pl.DataFrame({"symbol": symbol, "expiration": exps,
                                    "strike": [5100.0, 5150.0, 5100.0, 5150.0, 5000.0],
                                    "right": ["C", "P", "C", "P", "C"]}))

    def option_history_greeks_first_order(self, root, exp, **kw):
        self.calls.append(("greeks", root, exp, kw["date"]))
        d, end = kw["date"], time.fromisoformat(kw["end_time"])
        t = list(range(ms(time(9, 30)), ms(end) + 1, 1000))
        return Result(pl.DataFrame({"symbol": root, "ms_of_day": t, "date": di(d), "underlying_date": di(d),
                                    "underlying_ms_of_day": t,
                                    "underlying_price": [0.0] + [x / 1000 for x in t[1:]]}))  # price = seconds


@pytest.fixture
def md():
    return FakeMD()


@pytest.fixture
def client(settings, md):
    theta = ThetaClient(lambda: FakeClient(md), errors=tdx, sleep=lambda s: None)
    with TestClient(create_app(settings, calendar_fetch=fake_fetch(), theta=theta)) as c:
        yield c


def get(client, path, **params) -> pa.Table:
    r = client.get(path, params=params)
    assert r.status_code == 200, r.text
    assert r.headers["content-type"] == "application/vnd.apache.arrow.stream"
    return ipc.open_stream(r.content).read_all()


def et(t: time, d: date = D) -> datetime:
    return datetime.combine(d, t, tzinfo=ET)


def test_chain_defaults_to_the_nearest_expiration(client, md):
    t = get(client, "/chain", root="spxw", date="2024-03-14", time="12:00")
    df = pl.from_arrow(t)
    assert df.height == 4 and set(df["expiration"]) == {D} and set(df["ts"]) == {et(time(12))}
    assert t.schema.field("ts").type == pa.timestamp("us", tz=ET_NAME)
    assert "unit_id" not in t.schema.names and "interval_ms" not in t.schema.names
    assert df.select("strike", "right").rows() == [(5100.0, "C"), (5100.0, "P"), (5150.0, "C"), (5150.0, "P")]
    assert [c[0] for c in md.calls] == ["list", "quote"] and md.calls[0][1] == "quote"
    assert md.calls[1][2] == D and md.calls[1][4] == "1m" and md.calls[1][5] is None  # the whole chain at 1m
    n = len(md.calls)
    get(client, "/chain", root="SPXW", date="2024-03-14", time="15:00")
    assert len(md.calls) == n  # answered from the store


def test_chain_over_days_is_regular_hours_in_date_order(client, md):
    df = pl.from_arrow(get(client, "/chain", root="SPXW", start="2024-03-14", end="2024-03-18", right="C",
                           strike_min=5150))
    assert df["trade_date"].unique(maintain_order=True).to_list() == [D, D2, date(2024, 3, 18)]
    first = df.filter(pl.col("trade_date") == D)
    assert first["ts"].min() == et(time(9, 31)) and first["ts"].max() == et(time(16))  # no 09:30:00 row
    assert set(df["session"]) == {"rth"} and set(df["right"]) == {"C"} and set(df["strike"]) == {5150.0}
    assert first.height == 390
    assert (df["expiration"] == df["trade_date"]).all()  # each date's own nearest expiration


def test_coarser_intervals_are_cut_from_one_minute(client, md):
    df = pl.from_arrow(get(client, "/chain", root="SPXW", date="2024-03-14", interval="5m", strike_min=5150,
                           right="P"))
    assert df.height == 78 and df["ts"].min() == et(time(9, 35))
    assert (df["ts"].dt.minute() % 5 == 0).all() and (df["ts"].dt.second() == 0).all()
    assert all(c[4] == "1m" for c in md.calls if c[0] == "quote")


def test_named_expirations_and_time_range(client, md):
    df = pl.from_arrow(get(client, "/chain", root="SPXW", date="2024-03-14", expiration="2024-03-15,2024-03-14",
                           start_time="10:00", end_time="10:02", strike_max=5100, right="C"))
    assert df.select("expiration", "ts").rows() == [(e, et(time(10, m))) for e in (D, D2) for m in (0, 1, 2)]
    assert not [c for c in md.calls if c[0] == "list"]


def test_quotes_at_one_minute_use_the_chain_and_at_one_second_the_contract(client, md):
    p = dict(root="SPXW", expiration="2024-03-14", strike="5150", right="C", date="2024-03-14")
    m = pl.from_arrow(get(client, "/quotes", **p))
    assert m.height == 390 and set(m["strike"]) == {5150.0} and set(m["right"]) == {"C"}
    assert md.calls[-1][5] is None  # chain unit
    s = pl.from_arrow(get(client, "/quotes", **p, interval="1s", start_time="12:00:00", end_time="12:00:59"))
    assert s.height == 60 and md.calls[-1][4] == "1s" and md.calls[-1][5] == "5150"  # the contract alone
    ten = pl.from_arrow(get(client, "/quotes", **p, interval="10s", start_time="12:00:00", end_time="12:00:59"))
    assert ten["ts"].dt.second().to_list() == [0, 10, 20, 30, 40, 50] and md.calls[-1][4] == "1s"


def test_ticks_take_a_half_open_time_range(client, md):
    p = dict(root="SPXW", expiration="2024-03-14", strike="5100", right="P", date="2024-03-14", interval="tick")
    df = pl.from_arrow(get(client, "/quotes", **p, start_time="10:00", end_time="10:03"))
    assert df["ts"].to_list() == [et(time(10, m)) for m in (0, 1, 2)] and "seq" in df.columns


def test_index_bars_take_levels_in_start_end(client, md):
    df = pl.from_arrow(get(client, "/bars", symbol="SPX", date="2024-03-14"))
    first = df.row(0, named=True)
    assert df.height == 390 and first["bar_start"] == et(time(9, 30)) and first["bar_end"] == et(time(9, 31))
    # price = seconds of day: open is the level at 09:30:01, close the level at 09:31:00
    assert (first["open"], first["high"], first["low"], first["close"]) == (34201.0, 34260.0, 34201.0, 34260.0)
    assert df["bar_end"].max() == et(time(16)) and df["close"][-1] == 57600.0
    assert df["source"][0] == "SPXW 2024-03-14 5150 C" and set(df["session"]) == {"rth"}
    day = pl.from_arrow(get(client, "/bars", symbol="SPX", start="2024-11-29", end="2024-11-29", interval="1d"))
    assert day.select("bar_start", "bar_end", "open", "close").rows() == [
        (et(time(9, 30), HALF), et(time(13), HALF), 34201.0, 46800.0)]
    odd = pl.from_arrow(get(client, "/bars", symbol="SPX", date="2024-11-29", interval="11m"))
    assert odd["bar_end"][-1] == et(time(13), HALF) and odd["bar_start"][-1] == et(time(12, 59), HALF)


def test_nothing_matching_is_an_empty_answer_with_columns(client):
    t = get(client, "/chain", root="SPXW", date="2024-03-14", strike_min=9999)
    assert t.num_rows == 0 and "bid" in t.schema.names and "unit_id" not in t.schema.names
    w = get(client, "/chain", root="SPXW", date="2024-03-16")  # a Saturday
    assert w.num_rows == 0


@pytest.mark.parametrize("path,params,status,text", [
    ("/chain", dict(root="SPXW", date=TODAY), 409, "may still be incomplete"),
    ("/chain", dict(date="2024-03-14"), 400, "root is required"),
    ("/chain", dict(root="SPXW", date="2024-03-14", session="gth"), 400, "only rth"),
    ("/chain", dict(root="SPXW", date="2024-03-14", interval="7m"), 400, "dividing"),
    ("/chain", dict(root="SPXW", date="2024-03-14", kind="close", time="12:00"), 400, "time filters"),
    ("/chain", dict(root="SPXW", start="2024-03-15", end="2024-03-14"), 400, "end is before start"),
    ("/quotes", dict(root="SPXW", expiration="2024-03-14", strike="x", right="C", date="2024-03-14"), 400, "number"),
    ("/quotes", dict(root="SPXW", expiration="2024-03-14", strike="5100", right="C", date="2024-03-14",
                     kind="greeks", interval="tick"), 400, "no ticks"),
    ("/bars", dict(symbol="AAPL", date="2024-03-14"), 400, "Phase 5"),
])
def test_errors(client, path, params, status, text):
    r = client.get(path, params=params)
    assert r.status_code == status and text in r.json()["error"]


def test_a_bad_source_answer_is_502(settings):
    md = FakeMD(fail_on=D)
    theta = ThetaClient(lambda: FakeClient(md), errors=tdx, sleep=lambda s: None)
    with TestClient(create_app(settings, calendar_fetch=fake_fetch(), theta=theta)) as c:
        r = c.get("/chain", params=dict(root="SPXW", date="2024-03-14", expiration="2024-03-14"))
    assert r.status_code == 502 and "right" in r.json()["error"]


EOS = b"\xff\xff\xff\xff\x00\x00\x00\x00"  # Arrow's end-of-stream marker


def test_a_failure_mid_stream_never_reads_as_a_short_answer(settings):
    """pyarrow reads a stream cut short as a whole, shorter one, so the end-of-stream marker is what tells them apart
    (md.py requires it); over a real connection the response is also cut off mid-chunk."""
    md = FakeMD(fail_on=D2)
    theta = ThetaClient(lambda: FakeClient(md), errors=tdx, sleep=lambda s: None)
    with TestClient(create_app(settings, calendar_fetch=fake_fetch(), theta=theta),
                    raise_server_exceptions=False) as c:
        ok = c.get("/chain", params=dict(root="SPXW", date="2024-03-14", expiration="2024-03-14"))
        assert ok.content.endswith(EOS)
        try:
            r = c.get("/chain", params=dict(root="SPXW", start="2024-03-14", end="2024-03-18",
                                            expiration="2024-03-15"))
        except Exception:
            return  # the transport broke: also not a short answer
    assert r.status_code == 200 and not r.content.endswith(EOS)
    assert pl.from_arrow(ipc.open_stream(r.content).read_all())["trade_date"].unique().to_list() == [D]


# ---------------------------------------------------------------- jobs

def wait(client, job_id) -> dict:
    client.app.state.jobs.wait(job_id, timeout=60)
    return client.get(f"/jobs/{job_id}").json()


def test_a_job_stores_what_later_calls_read(client, md):
    r = client.post("/jobs", json={"requests": [
        {"call": "chain", "params": {"root": "SPXW", "start": "2024-03-14", "end": "2024-03-18"}},
        {"call": "bars", "params": {"symbol": "SPX", "date": "2024-03-14"}}]})
    assert r.status_code == 202 and r.json()["dates"] == 4
    j = wait(client, r.json()["id"])
    assert j["state"] == "done" and j["dates_done"] == 4 and j["errors"] == 0 and j["fetched"] == 4
    n = len(md.calls)
    assert get(client, "/chain", root="SPXW", start="2024-03-14", end="2024-03-18").num_rows == 3 * 4 * 390
    assert len(md.calls) == n  # all from the store
    again = wait(client, client.post("/jobs", json={"requests": [
        {"call": "chain", "params": {"root": "SPXW", "start": "2024-03-14", "end": "2024-03-18"}}]}).json()["id"])
    assert again["fetched"] == 0 and again["covered"] == 3
    assert [x["id"] for x in client.get("/jobs").json()["jobs"]] == [j["id"], again["id"]]
    assert client.get("/status").json()["jobs"]["done"] == 2


def test_a_job_goes_on_past_a_failed_date(settings):
    md = FakeMD(fail_on=D2)
    theta = ThetaClient(lambda: FakeClient(md), errors=tdx, sleep=lambda s: None)
    with TestClient(create_app(settings, calendar_fetch=fake_fetch(), theta=theta)) as c:
        r = c.post("/jobs", json={"requests": [{"call": "chain", "params": {
            "root": "SPXW", "start": "2024-03-14", "end": "2024-03-18", "expiration": "2024-03-18"}}]})
        j = wait(c, r.json()["id"])
    assert j["state"] == "done" and j["dates_done"] == 3 and j["errors"] == 1
    assert j["first_errors"][0]["date"] == "2024-03-15" and "IngestError" in j["first_errors"][0]["error"]


@pytest.mark.parametrize("body,status,text", [
    ({"requests": [{"call": "chain", "params": {"root": "SPXW", "date": TODAY}}]}, 409, "request 0"),
    ({"requests": [{"call": "sql", "params": {}}]}, 400, "call"),
    ({"requests": [{"call": "chain", "params": {"date": "2024-03-14"}}]}, 400, "root is required"),
    ({"requests": []}, 400, "requests"),
])
def test_job_requests_are_checked_before_queueing(client, body, status, text):
    r = client.post("/jobs", json=body)
    assert r.status_code == status and text in r.json()["error"]
    assert client.get("/jobs").json()["jobs"] == []


def test_unknown_job_is_404(client):
    assert client.get("/jobs/99").status_code == 404 and client.delete("/jobs/x").status_code == 404
