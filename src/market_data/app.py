"""The HTTP API: `GET /status`, `/calendar`, `/chain`, `/quotes`, `/bars` (README: Interface).

Typed calls answer in Arrow, streamed a trade date at a time (`reads.run`). Errors before the first date is ready
come back as JSON with a status: 400 for a request that can't be answered as asked, 409 for a date that may still be
incomplete, 502 when ThetaData's answer couldn't be stored, 503 when ThetaData or the calendar isn't available. A
failure after the stream has started ends it without Arrow's end-of-stream marker, so a client reading it gets an
error, never a silently short answer."""
from __future__ import annotations

import contextlib
from datetime import date, datetime, timezone
from importlib.metadata import version

import pyarrow as pa
import pyarrow.ipc as ipc
from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import QueryParams
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route

from .calendar import ET_NAME, Asset, CalendarError
from .calendar_store import CalendarService, Fetch
from .config import Settings
from .fetcher import Fetcher, NotStorable
from .ingest import IngestError
from .jobs import Jobs
from . import reads
from .reads import ContractFilter, ReadError, TimeFilter
from .store import Store
from .tables import ensure_tables
from .writer import relabel_pending
from .theta_client import ThetaClient, ThetaUnavailable, connect_production
from .writer import WriteError
from .thetadata import fetch_calendar_years

ARROW = "application/vnd.apache.arrow.stream"
ZSTD_ABOVE = 256 * 1024  # bytes in the first date's answer above which the stream's buffers are zstd-compressed


def error(status: int, message: str) -> JSONResponse:
    return JSONResponse({"error": message}, status_code=status)


def arrow_response(table: pa.Table) -> Response:
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, table.schema) as w:
        w.write_table(table)
    return Response(sink.getvalue().to_pybytes(), media_type=ARROW)


def status(request: Request) -> JSONResponse:
    state = request.app.state
    store = state.store.health()
    cal = state.calendar.health()
    body = {
        "service": "market-data",
        "version": version("market-data"),
        "started": state.started.isoformat(),
        "store": store,
        "calendar": cal,
        "thetadata": state.theta.health(),
        "jobs": state.jobs.health(),
    }
    return JSONResponse(body, status_code=200 if store["ok"] and cal["ok"] else 503)


def _date(q, name: str, default: date | None = None) -> date:
    v = q.get(name)
    if v is None:
        if default is None:
            raise ValueError(f"{name} is required (YYYY-MM-DD)")
        return default
    try:
        return date.fromisoformat(v)
    except ValueError:
        raise ValueError(f"{name} must be a date (YYYY-MM-DD)") from None


def calendar(request: Request) -> Response:
    """Sessions of one product over trade dates start..end (end defaults to start), as Arrow: trade_date, session,
    start, end (time-zone aware, ET). For an option, `expiration` makes its expiry date's sessions those of an
    expiring contract; without it the contract is taken as not expiring in the range."""
    q = request.query_params
    try:
        root = q.get("root")
        if not root:
            raise ValueError("root is required")
        try:
            asset = Asset(q.get("asset", "option"))
        except ValueError:
            raise ValueError("asset must be option or stock") from None
        start = _date(q, "start")
        end = _date(q, "end", start)
        exp = _date(q, "expiration") if "expiration" in q else None
        if end < start:
            raise ValueError("end is before start")
    except ValueError as e:
        return error(400, str(e))
    cal = request.app.state.calendar.calendar
    if cal is None:
        return error(503, "the calendar isn't loaded yet")
    rows = {"trade_date": [], "session": [], "start": [], "end": []}
    try:
        for td in cal.trading_days(start, end):
            for s in cal.sessions(root.upper(), td, exp, asset):
                rows["trade_date"].append(td)
                rows["session"].append(s.name)
                rows["start"].append(s.start)
                rows["end"].append(s.end)
    except CalendarError as e:
        return error(400, str(e))
    ts = pa.timestamp("us", tz=ET_NAME)
    table = pa.table(rows, schema=pa.schema([("trade_date", pa.date32()), ("session", pa.string()),
                                             ("start", ts), ("end", ts)]))
    return arrow_response(table)


# ---------------------------------------------------------------- typed calls

def _status_for(e: Exception) -> int:
    import thetadatadx as tdx
    if isinstance(e, NotStorable):
        return 409
    if isinstance(e, ThetaUnavailable):
        return 503
    if isinstance(e, (tdx.ThetaDataError, IngestError, WriteError)):
        return 502
    if isinstance(e, (ReadError, CalendarError, ValueError)):
        return 400
    return 500


class _Chunks:
    """A file-like sink for the Arrow writer whose bytes are taken out as they're written."""

    def __init__(self):
        self.parts: list[bytes] = []
        self.closed = False

    def write(self, b) -> int:
        self.parts.append(bytes(b))
        return len(b)

    def flush(self):
        pass

    def close(self):
        self.closed = True

    def take(self) -> bytes:
        out, self.parts = b"".join(self.parts), []
        return out


async def answer(request: Request, build) -> Response:
    """Run a read: the first date is answered before the response starts, so its errors get a status. Then the
    rest stream a date at a time."""
    state = request.app.state
    cal = state.calendar.calendar
    if cal is None:
        return error(503, "the calendar isn't loaded yet")
    q = request.query_params
    try:
        reads.check_session(q.get("session"))
        read = build(state, cal, q)
        tables = reads.run(read, state.fetcher, state.store)
        first = await run_in_threadpool(next, tables, None)
        schema = first.schema if first is not None else await run_in_threadpool(reads.schema, read, state.store)
    except Exception as e:
        status = _status_for(e)
        if status == 500:
            raise
        return error(status, str(e))
    compress = "zstd" if first is not None and first.nbytes > ZSTD_ABOVE else None
    sink = _Chunks()
    writer = ipc.new_stream(pa.PythonFile(sink, mode="w"), schema,
                            options=ipc.IpcWriteOptions(compression=compress))
    if first is not None:
        writer.write_table(first.cast(schema))
    head = sink.take()

    if first is None:  # nothing at all: the schema and the end marker, in one write
        writer.close()
        return Response(head + sink.take(), media_type=ARROW)

    def body():
        yield head
        try:
            for t in tables:
                writer.write_table(t.cast(schema))
                yield sink.take()
            writer.close()
            yield sink.take()
        finally:
            tables.close()

    return StreamingResponse(body(), media_type=ARROW, headers={"X-Arrow-Compression": compress or "none"})


def _q_date(q, name, default=None):
    try:
        return _date(q, name, default)
    except ValueError as e:
        raise ReadError(str(e)) from None


def _q_float(q, name):
    v = q.get(name)
    if v is None:
        return None
    try:
        return float(v)
    except ValueError:
        raise ReadError(f"{name} must be a number") from None


def _q_required(q, name):
    v = q.get(name)
    if not v:
        raise ReadError(f"{name} is required")
    return v


def _q_times(q) -> TimeFilter:
    t = lambda n: reads.parse_time(q[n], n) if q.get(n) else None
    return TimeFilter(at=t("time"), start=t("start_time"), end=t("end_time"))


def _q_range(q) -> tuple[date, date]:
    """`date`, or `start` and `end` (end defaults to start)."""
    if "date" in q:
        if "start" in q or "end" in q:
            raise ReadError("give date, or start and end, not both")
        d = _q_date(q, "date")
        return d, d
    start = _q_date(q, "start")
    return start, _q_date(q, "end", start)


def _chain(state, cal, q):
    """GET /chain: root; date or start/end; expiration (repeatable or comma-separated; default the nearest);
    kind quote|greeks|close|open_interest; interval (default 1m); time or start_time/end_time (ET); strike_min,
    strike_max, right."""
    start, end = _q_range(q)
    exps = [date.fromisoformat(x) for v in q.getlist("expiration") for x in v.split(",") if x] or None
    interval = reads.parse_interval(q["interval"]) if q.get("interval") else None
    return reads.chain(cal, state.fetcher, state.store, root=_q_required(q, "root"), start=start,
                       end=end, expirations=exps, kind=q.get("kind", "quote"), interval=interval,
                       times=_q_times(q), contracts=ContractFilter(strike_min=_q_float(q, "strike_min"),
                                                                   strike_max=_q_float(q, "strike_max"),
                                                                   right=q.get("right")))


def _quotes(state, cal, q):
    """GET /quotes: root, expiration, strike, right; date or start/end; kind quote|greeks|trade; interval tick or
    Ns/Nm (default 1m); time or start_time/end_time (ET)."""
    start, end = _q_range(q)
    return reads.quotes(cal, root=_q_required(q, "root"), expiration=_q_date(q, "expiration"),
                        strike=_q_float(q, "strike") if q.get("strike") else _q_required(q, "strike"),
                        right=_q_required(q, "right"), start=start, end=end, kind=q.get("kind", "quote"),
                        interval=reads.parse_interval(q.get("interval", "1m"), tick=True), times=_q_times(q))


def _bars(state, cal, q):
    """GET /bars: symbol; date or start/end; interval Ns/Nm or 1d (default 1m)."""
    start, end = _q_range(q)
    return reads.bars(cal, symbol=_q_required(q, "symbol"), start=start, end=end,
                      interval=reads.parse_interval(q.get("interval", "1m"), day=True))


async def chain_route(request: Request) -> Response:
    return await answer(request, _chain)


async def quotes_route(request: Request) -> Response:
    return await answer(request, _quotes)


async def bars_route(request: Request) -> Response:
    return await answer(request, _bars)


CALLS = {"chain": _chain, "quotes": _quotes, "bars": _bars}


def _job_reads(state, cal, body) -> tuple[list[dict], list[reads.Read]]:
    if not isinstance(body, dict) or not isinstance(body.get("requests"), list) or not body["requests"]:
        raise ReadError('the body is {"requests": [{"call": "chain" | "quotes" | "bars", "params": {...}}, ...]}')
    out = []
    for i, r in enumerate(body["requests"]):
        if not isinstance(r, dict) or r.get("call") not in CALLS or not isinstance(r.get("params", {}), dict):
            raise ReadError(f"request {i}: needs call (chain, quotes or bars) and params (an object)")
        pairs = [(k, str(x)) for k, v in r.get("params", {}).items()
                 for x in (v if isinstance(v, list) else [v])]
        q = QueryParams(pairs)
        try:
            reads.check_session(q.get("session"))
            read = CALLS[r["call"]](state, cal, q)
            reads.check_complete(read, state.fetcher.now())
        except Exception as e:
            raise type(e)(f"request {i}: {e}") from None
        out.append(read)
    return body["requests"], out


async def jobs_post(request: Request) -> Response:
    """POST /jobs: {"requests": [{"call": "chain", "params": {"root": "SPXW", "start": ..., "end": ...}}, ...]}.
    Every request is checked before the job is queued; 202 with the job."""
    state = request.app.state
    cal = state.calendar.calendar
    if cal is None:
        return error(503, "the calendar isn't loaded yet")
    try:
        body = await request.json()
    except ValueError:
        return error(400, "the body must be JSON")
    try:
        specs, rs = _job_reads(state, cal, body)
    except Exception as e:
        status = _status_for(e)
        if status == 500:
            raise
        return error(status, str(e))
    job = state.jobs.submit(specs, rs)
    return JSONResponse(job.view(), status_code=202)


def _job_id(request: Request) -> int | None:
    try:
        return int(request.path_params["id"])
    except ValueError:
        return None


def jobs_list(request: Request) -> JSONResponse:
    return JSONResponse({"jobs": [j.view() for j in request.app.state.jobs.all()]})


def job_get(request: Request) -> JSONResponse:
    job = request.app.state.jobs.get(_job_id(request))
    return JSONResponse(job.view()) if job else error(404, "no such job")


def job_delete(request: Request) -> JSONResponse:
    job = request.app.state.jobs.cancel(_job_id(request))
    return JSONResponse(job.view()) if job else error(404, "no such job")


_THETADATA = object()


def create_app(settings: Settings, calendar_fetch: Fetch | None | object = _THETADATA,
               theta: ThetaClient | None = None) -> Starlette:
    """One ThetaData client for everything (README: Fetching): `theta` replaces it in tests. `calendar_fetch`
    replaces ThetaData as the calendar's source (tests); by default the calendar comes through the shared client,
    and not at all without a key."""
    if theta is None:
        key = settings.thetadata_api_key
        theta = ThetaClient((lambda: connect_production(key)) if key else None)
    if calendar_fetch is _THETADATA:
        calendar_fetch = (lambda years: fetch_calendar_years(theta, years)) if settings.thetadata_api_key else None

    @contextlib.asynccontextmanager
    async def lifespan(app: Starlette):
        store = Store(settings)
        store.attach()
        cal = CalendarService(store, calendar_fetch, on_change=lambda c: relabel_pending(store, c))
        fetcher = Fetcher(store, lambda: cal.calendar, theta)
        jobs = Jobs(fetcher)
        try:
            await run_in_threadpool(ensure_tables, store)
            await run_in_threadpool(cal.start)  # may fetch from ThetaData: off the event loop
            app.state.store = store
            app.state.calendar = cal
            app.state.theta = theta
            app.state.fetcher = fetcher
            app.state.jobs = jobs
            app.state.started = datetime.now(timezone.utc)
            yield
        finally:
            await run_in_threadpool(cal.stop)
            await run_in_threadpool(jobs.close)
            fetcher.close()
            await run_in_threadpool(theta.close)
            store.close()

    return Starlette(routes=[Route("/status", status), Route("/calendar", calendar), Route("/chain", chain_route),
                             Route("/quotes", quotes_route), Route("/bars", bars_route),
                             Route("/jobs", jobs_post, methods=["POST"]), Route("/jobs", jobs_list),
                             Route("/jobs/{id}", job_get), Route("/jobs/{id}", job_delete, methods=["DELETE"])],
                     lifespan=lifespan)
