"""Prefetch jobs (README: Interface, jobs): a list of typed-call requests whose units are fetched and stored on the
server, so the work goes on if the client disconnects. Nothing is read back; a later call answers from the store.

- One job runs at a time, in the order submitted; within a job a few dates are fetched at once, at bulk priority, so
  interactive calls keep going first on ThetaData's slots.
- A date that fails is recorded and the job goes on; the job ends `done` with the errors listed, or `failed` if
  every date failed.
- Jobs are kept in memory: a restart forgets them (what they stored stays stored, so resubmitting is cheap).
"""
from __future__ import annotations

import itertools
import logging
import threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

from .fetcher import Fetcher
from .reads import LOOKAHEAD, Read
from .theta_client import Priority

log = logging.getLogger(__name__)

MAX_ERRORS = 100  # kept per job; the count goes on past it
KEEP = 200        # finished jobs remembered


@dataclass
class Job:
    id: int
    requests: list[dict]
    reads: list[Read] = field(repr=False)
    created: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    state: str = "queued"  # queued, running, done, failed, cancelled
    started: datetime | None = None
    finished: datetime | None = None
    dates: int = 0
    dates_done: int = 0
    units: int = 0
    fetched: int = 0
    covered: int = 0
    n_errors: int = 0
    errors: list[dict] = field(default_factory=list)
    cancel: threading.Event = field(default_factory=threading.Event, repr=False)

    def view(self) -> dict:
        iso = lambda t: t.isoformat() if t else None
        return {"id": self.id, "state": self.state, "created": iso(self.created), "started": iso(self.started),
                "finished": iso(self.finished), "requests": self.requests, "dates": self.dates,
                "dates_done": self.dates_done, "units": self.units, "fetched": self.fetched,
                "covered": self.covered, "errors": self.n_errors, "first_errors": self.errors}


class Jobs:
    def __init__(self, fetcher: Fetcher, lookahead: int = LOOKAHEAD):
        self.fetcher = fetcher
        self.lookahead = lookahead
        self._ids = itertools.count(1)
        self._jobs: dict[int, Job] = {}
        self._queue: deque[Job] = deque()
        self._cond = threading.Condition()
        self._stop = False
        self._thread = threading.Thread(target=self._loop, name="jobs", daemon=True)
        self._thread.start()

    def submit(self, requests: list[dict], reads: list[Read]) -> Job:
        job = Job(next(self._ids), requests, reads, dates=sum(len(r.days) for r in reads))
        with self._cond:
            self._jobs[job.id] = job
            self._queue.append(job)
            finished = [j.id for j in self._jobs.values() if j.finished]
            for old in finished[:max(0, len(finished) - KEEP)]:
                del self._jobs[old]
            self._cond.notify_all()
        log.info("job %d queued: %d request(s), %d date(s)", job.id, len(requests), job.dates)
        return job

    def get(self, job_id: int) -> Job | None:
        return self._jobs.get(job_id)

    def all(self) -> list[Job]:
        return list(self._jobs.values())

    def cancel(self, job_id: int) -> Job | None:
        job = self._jobs.get(job_id)
        if job:
            job.cancel.set()
            with self._cond:
                if job in self._queue:
                    self._queue.remove(job)
                    job.state, job.finished = "cancelled", datetime.now(timezone.utc)
        return job

    def health(self) -> dict:
        states = [j.state for j in self._jobs.values()]
        return {s: states.count(s) for s in ("queued", "running", "done", "failed", "cancelled")}

    def close(self) -> None:
        with self._cond:
            self._stop = True
            for j in self._jobs.values():
                j.cancel.set()
            self._cond.notify_all()
        self._thread.join(timeout=30)

    def wait(self, job_id: int, timeout: float | None = None) -> Job:
        """Until the job has finished (tests)."""
        job = self._jobs[job_id]
        with self._cond:
            self._cond.wait_for(lambda: job.finished is not None, timeout)
        return job

    def _loop(self) -> None:
        while True:
            with self._cond:
                self._cond.wait_for(lambda: self._stop or self._queue)
                if self._stop:
                    return
                job = self._queue.popleft()
            try:
                self._run(job)
            except Exception as e:  # a bug, not a failed date: record it and go on
                log.exception("job %d crashed", job.id)
                job.state = "failed"
                job.errors.append({"date": None, "error": f"{type(e).__name__}: {e}"})
            with self._cond:
                job.finished = datetime.now(timezone.utc)
                self._cond.notify_all()
            log.info("job %d %s: %d date(s), %d fetched, %d error(s)", job.id, job.state, job.dates_done,
                     job.fetched, job.n_errors)

    def _run(self, job: Job) -> None:
        job.state, job.started = "running", datetime.now(timezone.utc)
        lock = threading.Lock()

        def one(read: Read, d: date) -> None:
            if job.cancel.is_set():
                return
            try:
                got = self.fetcher.ensure(read.units(d), Priority.BULK)
                with lock:
                    job.units += got["units"]
                    job.fetched += got["fetched"]
                    job.covered += got["covered"]
            except Exception as e:
                with lock:
                    job.n_errors += 1
                    if len(job.errors) < MAX_ERRORS:
                        job.errors.append({"date": d.isoformat(), "error": f"{type(e).__name__}: {e}"})
            finally:
                with lock:
                    job.dates_done += 1

        with ThreadPoolExecutor(max_workers=self.lookahead, thread_name_prefix=f"job{job.id}") as pool:
            for read in job.reads:
                for d in read.days:
                    if job.cancel.is_set():
                        break
                    pool.submit(one, read, d)
        if job.cancel.is_set():
            job.state = "cancelled"
        elif job.dates and job.n_errors >= job.dates:
            job.state = "failed"
        else:
            job.state = "done"
