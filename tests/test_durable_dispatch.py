"""Persistent scheduling, causality, and failures at the commit boundary."""

import json
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

from agent_ticket import (
    ConcurrencyError,
    EventType,
    ExecutionStatus,
    InvalidTransitionError,
    TicketHub,
    TicketStatus,
)

ROOT = Path(__file__).resolve().parents[1]


class DurableDispatchTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = str(Path(directory.name) / "work.db")
        self.hub = self.open_hub(durable=True)
        self.hub.register_human("owner", "Owner")
        self.hub.register_agent("a", "Agent A")
        self.hub.register_agent("b", "Agent B")

    def open_hub(self, *, auto_dispatch=False, durable=None):
        hub = TicketHub(db_path=self.path, durable=durable, auto_dispatch=auto_dispatch)
        self.addCleanup(hub.close)
        return hub

    def ticket(self, assignee="a", **options):
        return self.hub.create_ticket("Work", "Goal", created_by="owner", assignee=assignee, **options)

    def pending(self):
        return [e for e in self.hub.list_executions() if e.status == ExecutionStatus.PENDING]

    def process(self, *args, expected=0):
        result = subprocess.run(
            [sys.executable, "-B", *args], cwd=ROOT, timeout=15, capture_output=True, text=True
        )
        self.assertEqual(result.returncode, expected, result.stderr)
        return result.stdout

    def test_process_dies_after_commit_before_notification(self):
        waiting = self.hub.request_input(
            self.ticket().id, actor_id="a", prompt="Approve?", target_id="owner"
        )
        self.hub.close()
        self.process("-c", textwrap.dedent("""
            import os, sys
            from agent_ticket import TicketHub
            hub = TicketHub(db_path=sys.argv[1])
            hub._notify_ticket_update = lambda: os._exit(71)
            hub.provide_input(sys.argv[2], actor_id="owner", reply="yes",
                              approved=True, expected_version=int(sys.argv[3]))
        """), self.path, waiting.id, str(waiting.version), expected=71)
        worker = textwrap.dedent("""
            import json, sys
            from agent_ticket import TicketHub
            hub = TicketHub(db_path=sys.argv[1], auto_dispatch=False)
            @hub.agent("a")
            def handle(ctx):
                assert ctx.last_input["approved"] is True
                ctx.resolve("accepted")
            print(json.dumps([hub.run_pending(), hub.get_ticket(sys.argv[2]).status.value]))
            hub.close()
        """)
        self.assertEqual(json.loads(self.process("-c", worker, self.path, waiting.id)), [1, "done"])
        self.assertEqual(json.loads(self.process("-c", worker, self.path, waiting.id)), [0, "done"])
        reader = self.open_hub()
        self.assertEqual([e.status for e in reader.list_executions()], [
            ExecutionStatus.CANCELLED, ExecutionStatus.SUCCEEDED,
        ])

    def test_offline_cli_producers_and_identical_reply_retry(self):
        self.process("-m", "agent_ticket", "--db", self.path, "create",
                     "--by", "owner", "--to", "a", "--title", "Offline", "--goal", "Wait")
        created, = self.pending()
        self.assertEqual(self.hub.run_pending(), 0)
        self.assertEqual(self.pending(), [created])

        @self.hub.agent("a")
        def handle(ctx):
            if ctx.last_input is None:
                ctx.request_input("Continue?", target_id="owner")
            else:
                ctx.resolve(ctx.last_input["reply"])

        self.assertEqual(self.hub.run_pending(), 1)
        waiting = self.hub.get_ticket(created.ticket_id)
        self.assertEqual(self.pending(), [])
        for _ in range(2):
            self.process("-m", "agent_ticket", "--db", self.path, "reply", waiting.id,
                         "--by", "owner", "--reply", "yes", "--expected-version", str(waiting.version))
        reply, = self.pending()
        self.assertEqual(reply.cause, EventType.INPUT_PROVIDED)
        self.assertEqual(reply.trigger_event_id, self.hub.list_events(waiting.id)[-1].id)
        self.assertEqual(self.hub.run_pending(), 1)
        self.assertEqual(self.hub.get_ticket(waiting.id).result_summary, "yes")
        self.assertEqual(self.hub.run_pending(), 0)

    def test_trigger_failure_rolls_back_creation_and_transition(self):
        conn = self.hub.store._conn
        conn.execute("""CREATE TEMP TRIGGER reject_turn BEFORE INSERT ON executions
                        BEGIN SELECT RAISE(ABORT, 'queue failed'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "queue failed"):
            self.ticket()
        self.assertEqual(self.hub.list_tickets(), [])
        self.assertEqual(self.hub.list_executions(), [])
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM ticket_events").fetchone()[0], 0)
        conn.execute("DROP TRIGGER reject_turn")
        ticket = self.ticket()
        before = self.hub.list_executions()
        conn.execute("""CREATE TEMP TRIGGER reject_turn BEFORE INSERT ON executions
                        BEGIN SELECT RAISE(ABORT, 'queue failed'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "queue failed"):
            self.hub.assign(ticket.id, actor_id="owner", assignee_id="b")
        self.assertEqual(self.hub.get_ticket(ticket.id), ticket)
        self.assertEqual(len(self.hub.list_events(ticket.id)), 1)
        self.assertEqual(self.hub.list_executions(), before)

    def test_parent_queue_failure_rolls_back_child_outcome_and_both_histories(self):
        parent = self.ticket()
        self.hub.register_agent("a", "A", lambda ctx: None)
        self.hub.process_ticket(parent.id)
        child = self.ticket("owner", parent_id=parent.id)
        before = self.hub.list_events(parent.id)
        self.hub.store._conn.execute("""CREATE TEMP TRIGGER reject_parent BEFORE INSERT ON executions
                                       BEGIN SELECT RAISE(ABORT, 'queue failed'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "queue failed"):
            self.hub.cancel(child.id, actor_id="owner")
        self.assertEqual(self.hub.get_ticket(child.id), child)
        self.assertEqual(len(self.hub.list_events(child.id)), 1)
        self.assertEqual(self.hub.list_events(parent.id), before)
        self.assertEqual(self.pending(), [])

    def test_waiting_closed_disabled_and_human_parents_are_not_dispatched(self):
        for case in ("waiting", "closed", "disabled", "human"):
            with self.subTest(case=case):
                parent = self.ticket("owner" if case == "human" else "a")
                child = self.ticket("owner", parent_id=parent.id, wake_parent_on_done=case != "disabled")
                if case == "waiting":
                    self.hub.request_input(parent.id, actor_id="a", prompt="Wait", target_id="owner")
                elif case == "closed":
                    self.hub.cancel(parent.id, actor_id="owner")
                elif case == "disabled":
                    self.hub.register_agent("a", "A", lambda ctx: None)
                    self.hub.process_ticket(parent.id)
                self.hub.cancel(child.id, actor_id="owner")
                self.assertEqual(self.pending(), [])
                events = self.hub.list_events(parent.id)
                self.assertEqual(events[-1].event_type == EventType.CHILD_COMPLETED, case in ("waiting", "human"))

    def test_review_and_return_for_changes_replace_pending_assignee(self):
        t = self.ticket("owner")
        self.assertEqual(self.pending(), [])
        seen = []

        @self.hub.agent("a")
        def author(ctx):
            seen.append(ctx.agent_id)
            if len(seen) == 1:
                ctx.submit_review("check", reviewer_id="b")
            else:
                ctx.resolve("corrected")

        self.hub.assign(t.id, actor_id="owner", assignee_id="a")
        self.assertEqual(self.hub.run_pending(), 1)
        review, = self.pending()
        self.assertEqual(review.assignee, "b")
        self.hub.request_changes(t.id, actor_id="b", feedback="revise", assignee_id="a")
        changed, = self.pending()
        self.assertEqual(changed.assignee, "a")
        self.assertEqual(self.hub.run_pending(), 1)
        self.assertEqual(seen, ["a", "a"])
        self.assertEqual([e.status for e in self.hub.list_executions()], [
            ExecutionStatus.SUCCEEDED, ExecutionStatus.CANCELLED, ExecutionStatus.SUCCEEDED,
        ])
        self.assertEqual(self.hub.get_ticket(t.id).status, TicketStatus.DONE)

    def test_manual_processing_and_resume_require_an_eligible_ticket(self):
        seen = []
        self.hub.register_agent("a", "A", lambda ctx: seen.append(ctx.execution_id))
        ticket = self.ticket()
        self.hub.process_ticket(ticket.id)
        self.hub.process_ticket(ticket.id)
        self.assertEqual(len(seen), 1)
        with self.assertRaises(ConcurrencyError):
            self.hub.resume_ticket(ticket.id, actor_id="owner", expected_version=ticket.version)
        current = self.hub.get_ticket(ticket.id)
        event = self.hub.resume_ticket(ticket.id, actor_id="owner", expected_version=current.version)
        turn, = self.pending()
        self.assertEqual(turn.trigger_event_id, event.id)
        self.hub.process_ticket(ticket.id)
        self.assertEqual(seen[-1], turn.id)
        waiting = self.hub.request_input(ticket.id, actor_id="a", target_id="owner", prompt="?")
        with self.assertRaises(InvalidTransitionError):
            self.hub.resume_ticket(ticket.id, actor_id="owner", expected_version=waiting.version)
        closed = self.hub.cancel(ticket.id, actor_id="owner")
        with self.assertRaises(InvalidTransitionError):
            self.hub.resume_ticket(ticket.id, actor_id="owner", expected_version=closed.version)
        self.assertEqual(self.pending(), [])

    def test_parent_stays_idle_and_wakes_coalesce_even_during_a_turn(self):
        seen = []
        started, release = Event(), Event()

        @self.hub.agent("a")
        def parent(ctx):
            seen.append(ctx.execution)
            if len(seen) == 1:
                for number in range(4):
                    ctx.spawn(str(number), "Handle", assignee="owner")
            elif len(seen) == 2:
                started.set()
                if not release.wait(5):
                    raise RuntimeError("Test did not release handler")
            else:
                ctx.resolve("all done")

        root = self.ticket()
        self.assertEqual(self.hub.run_pending(), 1)
        self.assertEqual(self.hub.run_pending(), 0)
        external = self.open_hub()
        children = external.list_tickets(parent_id=root.id)
        self.assertEqual(len(children), 4)
        for child in children:
            self.assertEqual(external.list_events(child.id)[0].execution_id, seen[0].id)
        external.cancel(children[0].id, actor_id="owner")
        first, = self.pending()
        external.cancel(children[1].id, actor_id="owner")
        merged, = self.pending()
        self.assertEqual(merged.id, first.id)
        self.assertEqual(merged.trigger_event_id, first.trigger_event_id)
        self.assertGreater(merged.through_seq, first.through_seq)
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(self.hub.run_pending)
            try:
                self.assertTrue(started.wait(5))
                for child in children[2:]:
                    external.cancel(child.id, actor_id="owner")
                follow_up, = self.pending()
                self.assertNotEqual(follow_up.id, merged.id)
                self.assertEqual(self.hub.run_pending(), 0)
            finally:
                release.set()
            self.assertEqual(result.result(), 1)
        self.assertEqual(self.hub.list_executions(root.id)[1].processed_seq, merged.through_seq)
        self.assertEqual(self.hub.run_pending(), 1)
        self.assertEqual(self.hub.run_pending(), 0)
        self.assertEqual(len(seen), 3)
        self.assertEqual(self.hub.list_executions(root.id)[-1].processed_seq, follow_up.through_seq)
        self.assertEqual(self.hub.get_ticket(root.id).status, TicketStatus.DONE)

    def test_handler_outputs_are_attributed_across_ticket_boundaries(self):
        @self.hub.agent("a")
        def child_handler(ctx):
            ctx.comment("working")
            ctx.add_artifact("report.md", "text")
            ctx.resolve("ready")

        parent = self.ticket("owner")
        child = self.ticket(parent_id=parent.id)
        self.assertEqual(self.hub.run_pending(), 1)
        execution, = self.hub.list_executions(child.id)
        self.assertEqual(execution.status, ExecutionStatus.SUCCEEDED)
        self.assertEqual(execution.processed_seq, 2)
        events = self.hub.list_events(child.id)
        self.assertEqual([event.execution_id for event in events], [None] + [execution.id] * 4)
        self.assertEqual(self.hub.list_artifacts(child.id)[0].execution_id, execution.id)
        self.assertEqual(self.hub.list_events(parent.id)[-1].execution_id, execution.id)
        self.assertEqual(self.hub.store._conn.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_handler_exception_after_handoff_cannot_fail_successor(self):
        worker = self.open_hub(auto_dispatch=True)

        @worker.agent("a")
        def first(ctx):
            ctx.assign("b")
            raise RuntimeError("late")

        @worker.agent("b")
        def second(ctx):
            ctx.resolve("second")

        with self.assertLogs("agent_ticket.hub", level="ERROR"):
            ticket = worker.create_ticket("Work", "Goal", created_by="owner", assignee="a")
            self.assertTrue(worker.wait_until_idle(5))
        self.assertEqual(worker.get_ticket(ticket.id).result_summary, "second")
        first_turn, second_turn = worker.list_executions(ticket.id)
        self.assertEqual(first_turn.status, ExecutionStatus.SUCCEEDED)
        self.assertEqual(second_turn.status, ExecutionStatus.SUCCEEDED)
        self.assertEqual(second_turn.cause, EventType.ASSIGNED)
        self.assertEqual(self.pending(), [])

    def test_exception_fails_only_current_execution(self):
        @self.hub.agent("a")
        def broken(ctx):
            raise RuntimeError("broken")

        ticket = self.ticket()
        with self.assertLogs("agent_ticket.hub", level="ERROR"):
            self.assertEqual(self.hub.run_pending(), 1)
        execution, = self.hub.list_executions(ticket.id)
        self.assertEqual(execution.status, ExecutionStatus.FAILED)
        self.assertIn("broken", execution.error)
        self.assertIsNone(execution.processed_seq)
        self.assertEqual(self.hub.get_ticket(ticket.id).status, TicketStatus.FAILED)
        self.assertEqual(self.hub.run_pending(), 0)

    def test_external_cancellation_fences_running_turn_and_pending_wake(self):
        other = self.open_hub()
        rejected = []

        @self.hub.agent("a")
        def handler(ctx):
            other.resume_ticket(ctx.ticket.id, actor_id="owner", expected_version=ctx.ticket.version)
            other.cancel(ctx.ticket.id, actor_id="owner")
            try:
                ctx.add_artifact("late", "ignored")
            except ConcurrencyError:
                rejected.append(ctx.execution_id)

        ticket = self.ticket()
        self.assertEqual(self.hub.run_pending(), 1)
        active, wake = self.hub.list_executions(ticket.id)
        self.assertEqual(rejected, [active.id])
        self.assertEqual(active.status, ExecutionStatus.CANCELLED)
        self.assertEqual(wake.status, ExecutionStatus.CANCELLED)
        self.assertEqual(self.hub.list_artifacts(ticket.id), [])
        self.assertEqual(self.hub.run_pending(), 0)

    def test_failed_open_claim_does_not_lose_or_duplicate_execution(self):
        ticket = self.ticket()
        original, = self.pending()
        self.hub.register_agent("a", "A", lambda ctx: None)
        conn = self.hub.store._conn
        conn.execute("""CREATE TEMP TRIGGER reject_start BEFORE UPDATE ON executions
                        WHEN NEW.status='running' BEGIN SELECT RAISE(ABORT, 'start failed'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "start failed"):
            self.hub.run_pending()
        self.assertEqual(self.hub.get_ticket(ticket.id), ticket)
        self.assertEqual(self.pending(), [original])
        self.assertEqual(len(self.hub.list_events(ticket.id)), 1)
        conn.execute("DROP TRIGGER reject_start")
        self.assertEqual(self.hub.run_pending(), 1)
        completed, = self.hub.list_executions()
        self.assertEqual(completed.id, original.id)
        self.assertEqual(completed.status, ExecutionStatus.SUCCEEDED)

    def test_unnamed_review_does_not_send_work_back_to_author(self):
        self.hub.register_agent("a", "A", lambda ctx: ctx.submit_review("ready"))
        ticket = self.ticket()
        self.assertEqual(self.hub.run_pending(), 1)
        self.assertEqual(self.hub.get_ticket(ticket.id).status, TicketStatus.IN_REVIEW)
        self.assertEqual(self.hub.run_pending(), 0)

    def test_one_candidate_can_start_only_once_across_connections(self):
        self.ticket()
        candidate, = self.pending()
        other = self.open_hub()
        seen = []
        for worker in (self.hub, other):
            worker.register_agent("a", "A", lambda ctx: seen.append(ctx.execution_id))
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda worker: worker._run_execution(candidate), (self.hub, other)))
        self.assertCountEqual(results, [True, False])
        self.assertEqual(seen, [candidate.id])

    def test_cli_can_enable_scheduling_without_a_live_worker(self):
        path = self.path + ".cli"
        producer = TicketHub(db_path=path)
        try:
            self.assertFalse(producer.durable)
            producer.register_human("owner", "Owner")
            producer.register_agent("a", "A")
        finally:
            producer.close()
        self.process("-m", "agent_ticket", "--db", path, "--durable", "create",
                     "--by", "owner", "--to", "a", "--title", "Offline", "--goal", "Wait")
        worker = TicketHub(db_path=path, auto_dispatch=False)
        self.addCleanup(worker.close)
        self.assertTrue(worker.durable)
        worker.register_agent("a", "A", lambda ctx: ctx.resolve("ok"))
        self.assertEqual(worker.run_pending(), 1)
        self.assertEqual(worker.list_tickets()[0].status, TicketStatus.DONE)

    def test_reply_can_be_retried_after_enqueue_failure(self):
        waiting = self.hub.request_input(
            self.ticket().id, actor_id="a", prompt="Approve?", target_id="owner"
        )
        conn = self.hub.store._conn
        conn.execute("""CREATE TEMP TRIGGER reject_reply BEFORE INSERT ON executions
                        BEGIN SELECT RAISE(ABORT, 'queue failed'); END""")
        args = dict(actor_id="owner", reply="yes", expected_version=waiting.version)
        with self.assertRaisesRegex(sqlite3.IntegrityError, "queue failed"):
            self.hub.provide_input(waiting.id, **args)
        self.assertEqual(self.hub.get_ticket(waiting.id), waiting)
        self.assertEqual(self.hub.list_events(waiting.id)[-1].event_type, EventType.INPUT_REQUESTED)
        self.assertEqual(self.pending(), [])
        conn.execute("DROP TRIGGER reject_reply")
        self.hub.provide_input(waiting.id, **args)
        self.hub.provide_input(waiting.id, **args)
        self.assertEqual(len(self.pending()), 1)
