"""Index levels rebuilt from one SPXW contract's Greeks: the contract chosen from the date's trade list, only
seconds with a level kept, labelled by the index's regular session."""
from datetime import date, datetime, time

import polars as pl
import pytest
import thetadatadx as tdx

from market_data.calendar import ET, Asset
from market_data.fetcher import Fetcher
from market_data.ingest import IngestError
from market_data.store import LAKE, Store
from market_data.tables import ensure_tables
from market_data.theta_client import ThetaClient
from market_data.units import Unit, plan
from market_data.writer import check_labels

from test_fetcher import NOW, FakeClient, Result, ms

D = date(2024, 3, 14)
HALF = date(2024, 11, 29)


def contracts(d: date) -> pl.DataFrame:
    exps = [int(d.strftime("%Y%m%d"))] * 3 + [int(d.strftime("%Y%m%d")) + 1] * 2
    return pl.DataFrame({"symbol": "SPXW", "expiration": exps, "strike": [5100.0, 5150.0, 5200.0, 4000.0, 6000.0],
                         "right": ["C", "P", "C", "C", "P"]})


def greeks(d: date, end: time, symbol="SPXW") -> pl.DataFrame:
    n = (ms(end) - ms(time(9, 30))) // 1000 + 1
    t = [ms(time(9, 30)) + i * 1000 for i in range(n)]
    di = int(d.strftime("%Y%m%d"))
    return pl.DataFrame({"symbol": symbol, "ms_of_day": t, "date": di, "underlying_date": di,
                         "underlying_ms_of_day": t, "underlying_price": [0.0] + [5150.0 + i / 100 for i in range(1, n)]})


class FakeMD:
    def __init__(self, symbol="SPXW", greeks_found=True):
        self.calls, self.symbol, self.greeks_found = [], symbol, greeks_found

    def option_list_contracts(self, list_type, d, symbol):
        self.calls.append(("list", list_type, d, symbol))
        return Result(contracts(d))

    def option_history_greeks_first_order(self, root, exp, **kw):
        self.calls.append(("greeks", root, exp, kw))
        if not self.greeks_found:
            raise tdx.NotFoundError("no Greeks before 2017")
        end = time.fromisoformat(kw["end_time"])
        return Result(greeks(kw["date"], end, self.symbol))


@pytest.fixture
def lake(settings):
    s = Store(settings)
    s.attach()
    ensure_tables(s)
    yield s
    s.close()


def fetcher(lake, cal, md):
    theta = ThetaClient(lambda: FakeClient(md), errors=tdx, sleep=lambda s: None)
    return Fetcher(lake, lambda: cal, theta, now=lambda: NOW)


def levels(lake):
    with lake.cursor() as cur:
        return cur.sql(f"SELECT * FROM {LAKE}.index_level ORDER BY ts").pl()


def test_index_sessions_are_regular_hours_only(cal):
    assert [(s.name, s.start.astimezone(ET).time(), s.end.astimezone(ET).time())
            for s in cal.sessions("SPX", HALF, asset=Asset.INDEX)] == [("rth", time(9, 30), time(13, 0))]


def test_levels_from_the_nearest_expiration_median_strike(lake, cal):
    md = FakeMD()
    f = fetcher(lake, cal, md)
    units = plan(cal, "index_level", "SPX", D, D, interval_ms=1000)
    assert f.ensure(units) == {"units": 1, "covered": 0, "fetched": 1}
    assert f.ensure(units)["covered"] == 1
    (_, kind, d, root), (_, src, exp, kw) = md.calls
    assert (kind, d, root, src, exp) == ("trade", D, "SPXW", "SPXW", D)
    assert (kw["strike"], kw["right"], kw["interval"], kw["start_time"], kw["end_time"]) == \
        ("5150", "C", "1s", "09:30:00", "16:00:00")
    got = levels(lake)
    assert got.height == 23_400  # 09:30:01..16:00:00; 09:30:00 has no level yet
    assert got["ts"].min() == datetime.combine(D, time(9, 30, 1), ET)
    assert got["ts"].max() == datetime.combine(D, time(16, 0), ET)
    assert set(got["session"]) == {"rth"} and set(got["source"]) == {"SPXW 2024-03-14 5150 C"}
    assert check_labels(lake, cal, "index_level", D, D)["mismatched"] == 0


def test_half_day_ends_at_the_early_close(lake, cal):
    f = fetcher(lake, cal, FakeMD())
    f.ensure(plan(cal, "index_level", "SPX", HALF, HALF, interval_ms=1000))
    assert levels(lake)["ts"].max() == datetime.combine(HALF, time(13, 0), ET)


def test_no_greeks_is_stored_as_empty(lake, cal):
    md = FakeMD(greeks_found=False)
    f = fetcher(lake, cal, md)
    u = Unit("index_level", "SPX", D, interval_ms=1000)
    f.ensure([u])
    f.ensure([u])
    assert levels(lake).height == 0 and len(md.calls) == 2  # list and Greeks once each


def test_rows_for_another_root_are_refused(lake, cal):
    f = fetcher(lake, cal, FakeMD(symbol="SPX"))
    with pytest.raises(IngestError, match="other roots"):
        f.ensure([Unit("index_level", "SPX", D, interval_ms=1000)])


def test_unknown_index_is_refused(lake, cal):
    with pytest.raises(ValueError, match="no option root"):
        fetcher(lake, cal, FakeMD()).ensure([Unit("index_level", "NDX", D, interval_ms=1000)])
