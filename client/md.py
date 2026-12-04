"""md.py: the client for the market-data service (README: Interface). One file, standard library plus pyarrow and
polars, so a client project can copy it or put this directory on its path.

    import md
    md.chain("SPXW", "2024-03-14", "12:00")              # the nearest expiration's chain at 12:00 ET
    md.chain("SPXW", "2024-03-14", start="2024-03-01", interval="5m", strike_min=5000)
    md.quotes("SPXW", "2024-03-14", 5150, "C", "2024-03-14", interval="1s")
    md.bars("SPX", "2024-03-01", "2024-03-31", "1m")
    md.join_bars(md.bars(...), md.chain(...))           # each bar with the snapshots at its bar_end

Every call answers regular hours only (other sessions aren't served yet). Times are time-zone aware, in ET. Pass
`stream=True` to get a generator of frames, about a trade date each, instead of one frame: a long range then never
has to fit in memory.

The service sends Arrow a date at a time. A failure after the answer has started cuts the stream off before Arrow's
end-of-stream marker; md.py checks for the marker and raises, so a cut-off answer never reads as a short one.

The service's address: MD_URL (default http://127.0.0.1:8780).
"""
from __future__ import annotations

import http.client
import json
import os
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterator
from datetime import date, time

import polars as pl
import pyarrow as pa
import pyarrow.ipc as ipc

URL = os.environ.get("MD_URL", "http://127.0.0.1:8780")
TIMEOUT = 600  # seconds to wait for the first date (a fetch from ThetaData can take a while)
EOS = b"\xff\xff\xff\xff\x00\x00\x00\x00"


class MDError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(f"{status}: {message}")
        self.status = status
        self.message = message


class _Tail:
    """Reads the response, keeping its last 8 bytes to check for the end-of-stream marker."""

    def __init__(self, raw):
        self.raw, self.tail, self.closed = raw, b"", False

    def read(self, n=-1):
        b = self.raw.read(n) if n is not None and n >= 0 else self.raw.read()
        if b:
            self.tail = (self.tail + bytes(b))[-8:]
        return b

    def readable(self):
        return True

    def close(self):
        self.closed = True


def _params(**kw) -> str:
    out = []
    for k, v in kw.items():
        if v is None:
            continue
        if isinstance(v, (list, tuple)):
            v = ",".join(str(x) for x in v)
        elif isinstance(v, (date, time)):
            v = v.isoformat()
        out.append((k, str(v)))
    return urllib.parse.urlencode(out)


def _open(path: str, **kw) -> tuple[pa.Schema, Iterator[pa.RecordBatch]]:
    url = f"{URL}{path}?{_params(**kw)}"
    try:
        resp = urllib.request.urlopen(url, timeout=TIMEOUT)
    except urllib.error.HTTPError as e:
        body = e.read()
        try:
            msg = json.loads(body)["error"]
        except (ValueError, KeyError, TypeError):
            msg = body.decode(errors="replace")[:500]
        raise MDError(e.code, msg) from None
    src = _Tail(resp)
    try:
        reader = ipc.open_stream(pa.PythonFile(src, mode="r"))
    except BaseException:
        resp.close()
        raise

    def batches():
        with resp:
            try:
                yield from reader
            except (http.client.IncompleteRead, OSError, pa.ArrowInvalid) as e:
                raise MDError(0, f"{path}: the answer was cut off ({type(e).__name__}); see the service's log") from e
            src.read()  # anything after the marker (nothing, normally)
            if src.tail != EOS:
                raise MDError(0, f"{path}: the answer was cut off (no end-of-stream marker); see the service's log")
    return reader.schema, batches()


def _frame(path: str, stream: bool, **kw):
    schema, batches = _open(path, **kw)
    if stream:
        return (pl.from_arrow(b) for b in batches)
    return pl.from_arrow(pa.Table.from_batches(list(batches), schema=schema))


def chain(root: str, date: date | str | None = None, time: time | str | None = None, *, start=None, end=None,
          expiration=None, kind: str = "quote", interval: str | None = None, start_time=None, end_time=None,
          strike_min: float | None = None, strike_max: float | None = None, right: str | None = None,
          stream: bool = False):
    """Whole chains per trade date: `date`, or `start`..`end`. `expiration`: a date or a list of them (default the
    nearest on or after each date). `kind`: quote, greeks, close (the session-close Greeks) or open_interest.
    `interval` (default 1m): Ns or Nm. `time`, or `start_time`/`end_time` (inclusive): ET times of day."""
    return _frame("/chain", stream, root=root, date=date, start=start, end=end, expiration=expiration, kind=kind,
                  interval=interval, time=time, start_time=start_time, end_time=end_time, strike_min=strike_min,
                  strike_max=strike_max, right=right)


def quotes(root: str, expiration, strike: float, right: str, date=None, *, start=None, end=None,
           kind: str = "quote", interval: str = "1m", time=None, start_time=None, end_time=None,
           stream: bool = False):
    """One contract. `kind`: quote, greeks or trade (trades with their quotes: interval tick). `interval`: tick,
    Ns or Nm. Tick ranges are start_time <= t < end_time; snapshot ranges include both ends."""
    return _frame("/quotes", stream, root=root, expiration=expiration, strike=f"{strike:g}", right=right, date=date,
                  start=start, end=end, kind=kind, interval=interval, time=time, start_time=start_time,
                  end_time=end_time)


def bars(symbol: str, start, end=None, interval: str = "1m", *, stream: bool = False):
    """Bars [bar_start, bar_end). Indexes (SPX) are built from 1-second levels: a bar takes the levels in
    (bar_start, bar_end], so its close is the level at bar_end. `interval`: Ns, Nm or 1d."""
    return _frame("/bars", stream, symbol=symbol, start=start, end=end, interval=interval)


def calendar(root: str, start, end=None, *, asset: str = "option", expiration=None) -> pl.DataFrame:
    """Sessions per trade date: trade_date, session, start, end."""
    return _frame("/calendar", False, root=root, start=start, end=end, asset=asset, expiration=expiration)


def status() -> dict:
    with urllib.request.urlopen(f"{URL}/status", timeout=30) as r:
        return json.load(r)


def join_bars(bars: pl.DataFrame, snapshots: pl.DataFrame, by: list[str] | None = None,
              suffix: str = "_snap") -> pl.DataFrame:
    """Each bar with the snapshots taken at its end (bar_end = ts), so the 10:00 quote meets the bar that finished
    at 10:00 and nothing from after the bar leaks in (README: Time semantics). `by`: extra join columns. A bar with
    no snapshot at its end keeps nulls."""
    s = snapshots.rename({"ts": "bar_end"})
    on = ["bar_end", *(by or [])]
    return bars.join(s, on=on, how="left", suffix=suffix)


# ---------------------------------------------------------------- jobs

def _json(method: str, path: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"{URL}{path}", data=data, method=method,
                                 headers={"Content-Type": "application/json"} if data else {})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        try:
            msg = json.loads(e.read())["error"]
        except (ValueError, KeyError, TypeError):
            msg = e.reason
        raise MDError(e.code, msg) from None


def prefetch(*requests: tuple[str, dict]) -> dict:
    """Queue a job that fetches and stores what these calls would read, on the server (it goes on if this process
    ends). Each request is (call, params), with params as the call takes them:

        job = md.prefetch(("chain", {"root": "SPXW", "start": "2022-01-03", "end": "2024-12-31"}))
        md.wait(job["id"])
    """
    def norm(v):
        return v.isoformat() if isinstance(v, (date, time)) else v
    body = {"requests": [{"call": c, "params": {k: norm(v) for k, v in p.items() if v is not None}}
                         for c, p in requests]}
    return _json("POST", "/jobs", body)


def job(job_id: int) -> dict:
    return _json("GET", f"/jobs/{job_id}")


def cancel(job_id: int) -> dict:
    return _json("DELETE", f"/jobs/{job_id}")


def wait(job_id: int, every: float = 5.0, progress: bool = True) -> dict:
    """Poll a job until it finishes; returns its last state."""
    import time as clock
    while True:
        j = job(job_id)
        if progress:
            print(f"job {job_id}: {j['state']}, {j['dates_done']}/{j['dates']} dates, {j['fetched']} fetched, "
                  f"{j['errors']} error(s)", flush=True)
        if j["finished"]:
            return j
        clock.sleep(every)
