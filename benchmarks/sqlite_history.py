"""Run from the checkout with python3 -m benchmarks.sqlite_history."""

import json
import platform
import sqlite3
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from functools import partial
from pathlib import Path
from unittest.mock import patch

from agent_ticket import TicketHub

HISTORY = 10_000
WRITERS = 4
WRITES = 250


def summary(values):
    ordered = sorted(values)
    return {f"p{p}_ms": round(ordered[(len(ordered) - 1) * p // 100] / 1e6, 4) for p in (50, 95, 100)}


def measure(operation, count=30):
    times = []
    for _ in range(count):
        start = time.perf_counter_ns()
        operation()
        times.append(time.perf_counter_ns() - start)
    return summary(times)


def run(path):
    waits = []
    elapsed = []
    errors = []
    barrier = threading.Barrier(WRITERS, timeout=15)

    class TimedConnection(sqlite3.Connection):
        def execute(self, sql, *args, **kwargs):
            if sql != "BEGIN IMMEDIATE":
                return super().execute(sql, *args, **kwargs)
            start = time.perf_counter_ns()
            try:
                return super().execute(sql, *args, **kwargs)
            finally:
                waits.append(time.perf_counter_ns() - start)

    def writer(index):
        actor = clients[index]
        barrier.wait()
        for number in range(WRITES):
            start = time.perf_counter_ns()
            try:
                actor.comment(ticket.id, actor_id="owner", text=f"{index}/{number}")
            except sqlite3.Error as exc:
                errors.append(str(exc))
            elapsed.append(time.perf_counter_ns() - start)

    results = {
        "python": platform.python_version(),
        "sqlite": sqlite3.sqlite_version,
        "platform": platform.system(),
        "os_release": platform.release(),
        "machine": platform.machine(),
        "history": HISTORY,
        "writers": WRITERS,
        "writes_per_writer": WRITES,
    }
    with ExitStack() as stack:
        hub = stack.enter_context(closing(TicketHub(db_path=path, durable=True, auto_dispatch=False)))
        hub.register_human("owner", "Owner")
        ticket = hub.create_ticket("History", "Measure", created_by="owner", assignee="owner")
        waiting = hub.request_input(ticket.id, actor_id="owner", target_id="owner", prompt="Ready?")

        def reply():
            return hub.provide_input(
                ticket.id, actor_id="owner", reply="yes", expected_version=waiting.version
            )

        reply()
        for i in range(HISTORY):
            hub.comment(ticket.id, actor_id="owner", text=f"comment {i:05d}")
        results["full_read"] = measure(lambda: hub.list_events(ticket.id))
        results["reply_replay"] = measure(reply)
        if hasattr(hub.store, "find_reply"):
            results["last_50"] = measure(
                lambda: hub.list_events(ticket.id, after_seq=HISTORY - 47, limit=50)
            )
        connect = partial(sqlite3.connect, factory=TimedConnection)
        with patch("agent_ticket.store.sqlite3.connect", connect):
            clients = [
                stack.enter_context(closing(TicketHub(db_path=path, auto_dispatch=False)))
                for _ in range(WRITERS)
            ]
        waits.clear()
        with ThreadPoolExecutor(WRITERS) as pool:
            list(pool.map(writer, range(WRITERS)))
        results.update(begin_immediate=summary(waits), write=summary(elapsed), failures=len(errors))
        events = hub.list_events(ticket.id)
        assert [e.seq for e in events] == list(range(1, HISTORY + 4 + WRITERS * WRITES - len(errors)))
        results["database_plus_wal_bytes"] = sum(
            p.stat().st_size for p in (path, Path(str(path) + "-wal")) if p.exists()
        )
    results["database_bytes"] = path.stat().st_size
    return results


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        print(json.dumps(run(Path(tmp) / "test.db"), indent=2))
