"""Streamed fetches: an answer taken chunk by chunk through ThetaDataDx's builders stores the same rows as the whole
answer would, a retried stream starts clean, and a failed one leaves nothing behind."""
from datetime import date, time

import polars as pl
import pytest
import thetadatadx as tdx

from market_data.fetcher import Fetcher, NotYetServed, streamed
from market_data.ingest import IngestError, continue_seq, convert
from market_data.store import LAKE, Store
from market_data.tables import ensure_tables
from market_data.theta_client import ThetaClient
from market_data.units import Unit, split

from test_fetcher import NOW, FakeClient, Result, ms, raw_quotes

D = date(2024, 3, 14)
TICK = Unit("option_quote_tick", "SPXW", D, expiration=D)  # the whole chain's ticks, to cross contracts


def ticks() -> pl.DataFrame:
    """Two contracts' quote ticks, three per millisecond at a few times, in ThetaData's order (contract, then time)."""
    one = pl.concat([raw_quotes(start=t, end=t) for t in (time(9, 30), time(12, 0), time(15, 59))] * 3)
    return one.sort("strike", "right", "ms_of_day", maintain_order=True)


class Builder:
    def __init__(self, md, args):
        self.md, self.args, self.kw = md, args, {}

    def __getattr__(self, name):
        def setter(value):
            self.kw[name] = value
            return self
        return setter

    def stream(self, handler):
        self.md.calls.append((self.args, self.kw))
        step = self.md.script.pop(0) if self.md.script else None
        if step is not None and not callable(step):
            raise step
        df = self.md.answer
        for i in range(0, df.height, self.md.chunk):
            if callable(step) and step(i):
                raise tdx.NetworkError("dropped mid-stream")
            handler(Result(df.slice(i, self.md.chunk)))


class FakeMD:
    def __init__(self, answer, chunk=7, script=()):
        self.answer, self.chunk, self.script, self.calls = answer, chunk, list(script), []

    def option_history_quote_builder(self, symbol, expiration):
        return Builder(self, (symbol, expiration))


@pytest.fixture
def lake(settings):
    s = Store(settings)
    s.attach()
    ensure_tables(s)
    yield s
    s.close()


def fetcher(lake, cal, md, tmp_path):
    theta = ThetaClient(lambda: FakeClient(md), errors=tdx, sleep=lambda s: None)
    return Fetcher(lake, lambda: cal, theta, now=lambda: NOW, tmp_dir=tmp_path / "parts")


def stored(lake) -> pl.DataFrame:
    with lake.cursor() as cur:
        return cur.sql(f"SELECT strike, \"right\", ts, seq FROM {LAKE}.option_quote_tick").pl()


def test_which_units_stream():
    assert streamed(TICK) and streamed(Unit("option_trade_quote", "SPXW", D, expiration=D, strike=5145.0, right="C"))
    assert streamed(Unit("option_quote", "SPXW", D, expiration=D, interval_ms=1000))
    assert not streamed(Unit("option_quote", "SPXW", D, expiration=D, interval_ms=60_000))
    assert not streamed(Unit("option_close_greeks", "SPXW", D, expiration=D))


def test_seq_runs_on_across_chunks():
    whole = convert(TICK, ticks())
    counts, parts = {}, []
    for i in range(0, ticks().height, 5):
        parts.append(continue_seq(convert(TICK, ticks().slice(i, 5)), counts))
    assert pl.concat(parts).equals(whole)


def test_streamed_unit_stores_what_the_whole_answer_would(lake, cal, tmp_path):
    md = FakeMD(ticks(), chunk=7)  # 7 doesn't divide a contract's 9 ticks, so contracts span chunks
    f = fetcher(lake, cal, md, tmp_path)
    assert f.ensure([TICK]) == {"units": 1, "covered": 0, "fetched": 1}
    assert f.ensure([TICK])["covered"] == 1 and len(md.calls) == 1
    want = convert(TICK, ticks()).select("strike", "right", "ts", "seq")
    got = stored(lake)
    assert got.height == ticks().height
    assert got.sort("strike", "right", "seq").equals(want.sort("strike", "right", "seq"))
    assert got.equals(got.sort("strike", "right", "ts", "seq"))  # written in the table's sort
    with lake.cursor() as cur:
        assert cur.execute(f"SELECT n_rows FROM {LAKE}.coverage").fetchall() == [(ticks().height,)]
    assert list((tmp_path / "parts").iterdir()) == []
    assert md.calls[0][1]["interval"] == "tick" and md.calls[0][1]["start_time"] == "09:30:00"


def test_a_stream_dropped_midway_starts_again_clean(lake, cal, tmp_path):
    md = FakeMD(ticks(), chunk=7, script=[lambda i: i >= 21])  # first attempt dies after three chunks
    f = fetcher(lake, cal, md, tmp_path)
    f.ensure([TICK])
    assert len(md.calls) == 2
    got = stored(lake)
    assert got.height == ticks().height and got.select("strike", "right", "seq").is_unique().all()


def test_not_found_is_stored_empty(lake, cal, tmp_path):
    md = FakeMD(ticks(), script=[tdx.NotFoundError("nothing")])
    f = fetcher(lake, cal, md, tmp_path)
    f.ensure([TICK])
    assert split(lake, [TICK]) == ([TICK], []) and stored(lake).height == 0


def test_not_found_on_a_recent_day_thetadata_isnt_serving_stores_nothing(lake, cal, tmp_path):
    md = FakeMD(ticks(), script=[tdx.NotFoundError("nothing")])
    md.option_list_contracts = lambda list_type, d, symbol: (_ for _ in ()).throw(tdx.NotFoundError("nothing"))
    f = fetcher(lake, cal, md, tmp_path)
    u = Unit("option_quote_tick", "SPXW", date(2026, 11, 20), expiration=date(2026, 11, 20), strike=5145.0,
             right="C")
    with pytest.raises(NotYetServed):
        f.ensure([u])
    assert split(lake, [u]) == ([], [u]) and stored(lake).height == 0


def test_a_bad_chunk_stores_nothing_and_leaves_no_parts(lake, cal, tmp_path):
    bad = ticks().with_columns(right=pl.when(pl.int_range(pl.len()) == 20).then(pl.lit("X"))
                               .otherwise(pl.col("right")))
    md = FakeMD(bad, chunk=7)
    f = fetcher(lake, cal, md, tmp_path)
    with pytest.raises(IngestError):
        f.ensure([TICK])
    assert split(lake, [TICK]) == ([], [TICK]) and stored(lake).height == 0
    assert list((tmp_path / "parts").iterdir()) == []


def test_big_units_go_in_as_sorted_batches(lake, cal, tmp_path, monkeypatch):
    """Batches cut at BATCH_ROWS, parts ordered by their first key whatever order they arrived in: each data file
    holds its own strikes."""
    from market_data import writer
    monkeypatch.setattr(writer, "BATCH_ROWS", 10)
    one = lambda k, r: ticks().filter((pl.col("strike") == k) & (pl.col("right") == r))
    shuffled = pl.concat([one(5150.0, "C"), one(5100.0, "C"), one(5150.0, "P"), one(5100.0, "P")])
    md = FakeMD(shuffled, chunk=9)  # one chunk per contract, strikes interleaved; in arrival order, batches would mix
    f = fetcher(lake, cal, md, tmp_path)
    f.ensure([TICK])
    assert stored(lake).height == ticks().height
    with lake.cursor() as cur:
        files = [r[0] for r in cur.execute(f"SELECT data_file FROM ducklake_list_files('{LAKE}', 'option_quote_tick')")
                 .fetchall()]
        ranges = sorted(cur.execute("SELECT min(strike), max(strike) FROM read_parquet(?, filename=true) "
                                    "GROUP BY filename", [files]).fetchall())
    assert len(files) == 2 and ranges == [(5100.0, 5100.0), (5150.0, 5150.0)]


def test_store_runs_under_the_configured_memory_limit(settings):
    import dataclasses
    s = Store(dataclasses.replace(settings, duckdb_memory_limit="300MB"))
    s.attach()
    try:
        with s.cursor() as cur:
            limit, spill = cur.execute("SELECT current_setting('memory_limit'), current_setting('temp_directory')"
                                       ).fetchone()
        assert limit.startswith("286") and spill == str(settings.data_dir / "tmp" / "duckdb")  # 300MB in MiB
    finally:
        s.close()


def test_store_loads_extensions_from_the_configured_directory(settings, tmp_path):
    """The installed service never downloads: its extensions sit in a directory filled at install time."""
    import dataclasses
    import shutil
    from pathlib import Path
    import duckdb
    ext = tmp_path / "ext"
    src = Path(duckdb.connect().execute("SELECT current_setting('extension_directory')").fetchone()[0] or
               Path.home() / ".duckdb" / "extensions")
    shutil.copytree(src, ext)
    for p in [ext, *ext.rglob("*")]:
        p.chmod(p.stat().st_mode & ~0o222)  # read-only, as under the service: INSTALL mustn't need to write
    s = Store(dataclasses.replace(settings, duckdb_extension_dir=ext))
    s.attach()
    try:
        with s.cursor() as cur:
            assert cur.execute("SELECT current_setting('extension_directory')").fetchone()[0] == str(ext)
            assert cur.execute("SELECT count(*) FROM duckdb_extensions() WHERE loaded AND extension_name IN "
                               "('ducklake', 'postgres_scanner')").fetchone()[0] == 2
    finally:
        s.close()
