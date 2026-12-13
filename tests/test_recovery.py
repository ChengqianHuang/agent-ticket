"""Attempt fencing, durable effects and recovery between independent processes."""

import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

from agent_ticket import (
    ConcurrencyError,
    EventType,
    ExecutionStatus,
    IdempotencyConflict,
    RetryableError,
    TicketContext,
    TicketError,
    TicketHub,
)

ROOT = Path(__file__).resolve().parents[1]
WORKER = """
import sys, time
from agent_ticket import TicketHub
hub = TicketHub(db_path=sys.argv[1], auto_dispatch=False, lease_seconds=0.5)
@hub.agent("bot")
def handle(ctx):
    report = ctx.add_artifact("report", "result", key="report")
    child = ctx.spawn("child", "inspect", assignee="owner", key="child")
    ctx.comment("submitted", key="note")
    print(report.id, child.id, ctx.effect_key("external"), flush=True)
    if sys.argv[2] == "pause":
        time.sleep(60)
    ctx.resolve("complete")
assert hub.run_pending() == 1
hub.close()
"""


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / "recovery.db")
        self.hub = TicketHub(
            db_path=self.path,
            durable=True,
            auto_dispatch=False,
            lease_seconds=0.4,
            max_attempts=2,
            retry_delay=0,
        )
        self.addCleanup(self.hub.close)
        self.hub.register_human("owner", "Owner")
        self.hub.register_agent("bot", "Bot")

    def create(self):
        return self.hub.create_ticket("title", "goal", created_by="owner", assignee="bot")

    def start(self):
        (candidate,) = self.hub.store.pending_executions()
        return self.hub.store.start_execution(
            candidate, worker_id="manual", lease_seconds=30, max_attempts=2
        )

    def expire(self):
        with sqlite3.connect(self.path) as conn:
            conn.execute("UPDATE executions SET lease_until=0 WHERE status='running'")
        conn.close()

    def test_kill_after_artifact_then_restart_another_worker(self):
        subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "agent_ticket",
                "--db",
                self.path,
                "create",
                "--by",
                "owner",
                "--to",
                "bot",
                "--title",
                "offline",
                "--goal",
                "run",
            ],
            cwd=ROOT,
            check=True,
            capture_output=True,
            timeout=10,
        )
        cmd = [sys.executable, "-B", "-c", WORKER, self.path]
        with subprocess.Popen(cmd + ["pause"], cwd=ROOT, stdout=subprocess.PIPE, text=True) as worker:
            try:
                with ThreadPoolExecutor(1) as pool:
                    read = pool.submit(worker.stdout.readline)
                    try:
                        first = read.result(timeout=8)
                    finally:
                        worker.kill()
                        worker.wait(timeout=5)
            finally:
                if worker.poll() is None:
                    worker.kill()
        self.assertTrue(first)
        (running,) = self.hub.list_executions()
        time.sleep(max(0, running.lease_until - time.time()) + 0.05)
        second = subprocess.run(
            cmd + ["finish"], cwd=ROOT, check=False, capture_output=True, text=True, timeout=10
        )
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertEqual(first, second.stdout)
        (done,) = self.hub.list_executions()
        self.assertEqual((done.status, done.generation), (ExecutionStatus.SUCCEEDED, 2))
        self.assertEqual([a.outcome for a in self.hub.list_attempts(done.id)], ["expired", "succeeded"])
        self.assertEqual(len(self.hub.list_artifacts(done.ticket_id)), 1)
        self.assertEqual(len(self.hub.list_tickets(parent_id=done.ticket_id)), 1)
        self.assertEqual(
            sum(e.event_type == EventType.COMMENT for e in self.hub.list_events(done.ticket_id)), 1
        )

    def test_fence_every_late_mutation_and_ack_at_same_ticket_version(self):
        ticket = self.create()
        first, snapshot = self.start()
        stale = TicketContext(self.hub, snapshot, "bot", first)
        stale.add_artifact("item", "original", key="item")
        self.expire()
        with self.assertRaises(ConcurrencyError):
            stale.comment("expired")
        second, current = self.start()
        self.assertEqual(current, snapshot)
        self.assertFalse(self.hub.store.renew_execution(first, 60))
        self.hub.store.finish_execution(first)
        before = self.hub.list_events(ticket.id)
        for action in (
            lambda: stale.comment("late"),
            lambda: stale.spawn("late", "late"),
            lambda: stale.add_artifact("item", "original", key="item"),
            lambda: stale.assign("owner"),
            lambda: stale.request_input("?", target_id="owner"),
            lambda: stale.resolve("late"),
            lambda: stale.fail("late"),
            lambda: stale.submit_review("late", reviewer_id="owner"),
        ):
            with self.assertRaises(ConcurrencyError):
                action()
        self.assertEqual(self.hub.list_events(ticket.id), before)
        self.assertEqual(self.hub.list_tickets(parent_id=ticket.id), [])
        TicketContext(self.hub, current, "bot", second).resolve("winner")
        self.assertEqual(self.hub.get_ticket(ticket.id).result_summary, "winner")

    def test_retry_freezes_input_preserves_wake_and_rejects_conflicting_effect(self):
        calls = []

        @self.hub.agent("bot")
        def handle(ctx):
            calls.append(ctx.execution)
            if len(calls) == 1:
                ctx.comment("once")
                ctx.add_artifact("patch", "one", key="patch")
                raise RetryableError("busy")
            if len(calls) == 2:
                ctx.comment("once")
                with self.assertRaises(IdempotencyConflict):
                    ctx.add_artifact("patch", "different", key="patch")
            else:
                ctx.resolve("done")

        t = self.create()
        self.hub.run_pending()
        (current,) = self.hub.list_executions()
        self.assertIsNotNone(current.next_retry_at)
        self.assertEqual(current.error, "busy")
        self.hub.resume_ticket(t.id, actor_id="owner", expected_version=current.ticket_version)
        self.assertEqual(self.hub.run_pending(), 1)
        self.assertEqual(self.hub.run_pending(), 1)
        self.assertEqual(calls[0].through_seq, calls[1].through_seq)
        self.assertGreater(calls[2].through_seq, calls[1].through_seq)
        self.assertEqual(len(self.hub.list_artifacts(t.id)), 1)
        self.assertEqual(sum(e.event_type == EventType.COMMENT for e in self.hub.list_events(t.id)), 1)

    def test_attempt_budget_and_cancellation_during_retry(self):
        @self.hub.agent("bot")
        def handle(ctx):
            raise RetryableError("busy")

        first = self.create()
        self.hub.run_pending()
        self.hub.cancel(first.id, actor_id="owner")
        self.assertEqual(self.hub.run_pending(), 0)
        (cancelled,) = self.hub.list_executions(first.id)
        self.assertIsNone(cancelled.next_retry_at)
        t = self.create()
        self.hub.run_pending()
        with self.assertLogs("agent_ticket.hub", level="ERROR"):
            self.hub.run_pending()
        self.assertEqual(self.hub.run_pending(), 0)
        (failed,) = self.hub.list_executions(t.id)
        self.assertEqual((failed.generation, failed.status), (2, ExecutionStatus.FAILED))

    def test_heartbeat_and_shutdown_drain_without_claiming_second_ticket(self):
        entered, release = Event(), Event()

        @self.hub.agent("bot")
        def handler(ctx):
            entered.set()
            release.wait(timeout=5)
            ctx.resolve("done")

        self.create()
        self.create()
        reader = TicketHub(db_path=self.path, auto_dispatch=False)
        self.addCleanup(reader.close)
        with ThreadPoolExecutor(2) as pool:
            run = pool.submit(self.hub.run_pending)
            self.assertTrue(entered.wait(3))
            closing = pool.submit(self.hub.close)
            try:
                time.sleep(0.65)
                self.assertFalse(closing.done())
                self.assertGreater(reader.list_executions()[0].lease_until, time.time())
                self.assertEqual(len(reader.store.pending_executions()), 1)
            finally:
                release.set()
            self.assertEqual(run.result(), 1)
            closing.result()
        self.assertEqual(
            [e.status for e in reader.list_executions()],
            [ExecutionStatus.SUCCEEDED, ExecutionStatus.PENDING],
        )

    def test_expired_claims_have_a_finite_budget(self):
        self.create()
        for _ in range(2):
            self.start()
            self.expire()
        self.assertIsNone(self.start())
        (failed,) = self.hub.list_executions()
        self.assertEqual(failed.status, ExecutionStatus.FAILED)
        self.assertEqual(self.hub.store.pending_executions(), [])

    def test_handler_cannot_wait_for_its_own_shutdown(self):
        @self.hub.agent("bot")
        def handler(ctx):
            with self.assertRaises(TicketError):
                self.hub.close()
            ctx.resolve("returned")

        self.create()
        self.assertEqual(self.hub.run_pending(), 1)
        self.assertEqual(self.hub.list_executions()[0].status, ExecutionStatus.SUCCEEDED)
