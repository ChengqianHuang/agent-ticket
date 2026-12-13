"""A handler can only write on behalf of the turn it received."""

import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from unittest.mock import patch

from agent_ticket import ConcurrencyError, EventType, TicketContext, TicketHub, TicketStatus


class TurnLifetimeTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        db = str(Path(directory.name) / "turns.db")
        self.hub = TicketHub(db_path=db, auto_dispatch=False)
        self.other = TicketHub(db_path=db, auto_dispatch=False)
        self.addCleanup(self.hub.close)
        self.addCleanup(self.other.close)
        self.hub.register_human("owner", "Owner")
        self.hub.register_agent("a", "A")
        self.hub.register_agent("b", "B")

    def create(self):
        return self.hub.create_ticket("Patch", "Review", created_by="owner", assignee="a")

    def assert_unchanged(self, expected, events, inbox):
        self.assertEqual(self.hub.get_ticket(expected.id), expected)
        self.assertEqual(self.hub.list_events(expected.id), events)
        self.assertEqual(self.hub.list_artifacts(expected.id), [])
        self.assertEqual(self.hub.list_tickets(parent_id=expected.id), [])
        for participant in ("owner", "a", "b"):
            tickets = self.hub.list_inbox(participant)
            self.assertEqual(expected in tickets, participant == inbox)

    def test_external_changes_invalidate_every_write_even_after_refresh(self):
        for action, inbox in [("transfer", "b"), ("round_trip", "a"), ("wait", "owner"), ("cancel", None)]:
            with self.subTest(action=action):
                ticket = self.create()
                barrier = Barrier(2, timeout=5)
                rejected = []
                snapshots = []

                @self.hub.agent("a")
                def worker(ctx):
                    barrier.wait()
                    barrier.wait()
                    snapshots.append(ctx.ticket)
                    for name, operation in (
                        ("comment", lambda: ctx.comment("late")),
                        ("spawn", lambda: ctx.spawn("late", "late")),
                        ("artifact", lambda: ctx.add_artifact("late", "late")),
                        ("assign", lambda: ctx.assign("b")),
                        ("request", lambda: ctx.request_input("late", target_id="owner")),
                        ("review", lambda: ctx.submit_review("late", reviewer_id="b")),
                        ("resolve", lambda: ctx.resolve("late")),
                        ("fail", lambda: ctx.fail("late")),
                    ):
                        try:
                            operation()
                        except ConcurrencyError:
                            rejected.append(name)

                with ThreadPoolExecutor(max_workers=1) as pool:
                    turn = pool.submit(self.hub.process_ticket, ticket.id)
                    barrier.wait()
                    if action == "cancel":
                        current = self.other.cancel(ticket.id, actor_id="owner")
                    elif action == "wait":
                        current = self.other.request_input(
                            ticket.id, actor_id="owner", prompt="Approve?", target_id="owner"
                        )
                    else:
                        current = self.other.assign(ticket.id, actor_id="owner", assignee_id="b")
                        if action == "round_trip":
                            current = self.other.assign(ticket.id, actor_id="owner", assignee_id="a")
                    events = self.other.list_events(ticket.id)
                    barrier.wait()
                    turn.result(timeout=5)

                self.assertEqual(snapshots, [current])
                self.assert_unchanged(current, events, inbox)
                self.assertEqual(rejected, [
                    "comment", "spawn", "artifact", "assign", "request", "review", "resolve", "fail"
                ])

    def test_exception_after_yield_preserves_committed_decision(self):
        for action, inbox in [("assign", "b"), ("wait", "owner"), ("review", "b"), ("cancel", None)]:
            with self.subTest(action=action):
                ticket = self.create()
                committed = []

                @self.hub.agent("a")
                def worker(ctx):
                    if action == "assign":
                        current = ctx.assign("b")
                    elif action == "wait":
                        current = ctx.request_input("Approve?", target_id="owner")
                    elif action == "review":
                        current = ctx.submit_review("Ready", reviewer_id="b")
                    else:
                        current = self.other.cancel(ticket.id, actor_id="owner")
                    committed.append((current, ctx.events))
                    raise RuntimeError("late exception")

                with self.assertLogs("agent_ticket.hub", level="ERROR"):
                    self.hub.process_ticket(ticket.id)
                self.assert_unchanged(*committed[0], inbox)

    def test_returned_context_is_read_only_and_new_turn_can_finish(self):
        ticket = self.create()
        captured = []

        @self.hub.agent("a")
        def worker(ctx):
            if not captured:
                captured.append(ctx)
                return
            ctx.comment("fresh")
            ctx.add_artifact("patch", "ok")
            ctx.resolve("done")

        self.hub.process_ticket(ticket.id)
        old = captured[0]
        self.assertEqual(old.ticket.status, TicketStatus.IN_PROGRESS)
        with self.assertRaises(ConcurrencyError):
            old.resolve("late")
        self.hub.process_ticket(ticket.id)
        self.assertEqual(old.ticket.status, TicketStatus.DONE)
        self.assertEqual(len(old.artifacts), 1)
        self.assertEqual(old.events[-1].event_type, EventType.STATUS_CHANGED)

    def test_auto_dispatch_runs_new_owner_after_previous_owner_raises(self):
        self.hub.auto_dispatch = True

        @self.hub.agent("a")
        def transfer(ctx):
            ctx.assign("b")
            raise RuntimeError("after handoff")

        @self.hub.agent("b")
        def finish(ctx):
            ctx.add_artifact("patch", "accepted")
            ctx.resolve("ready")

        with self.assertLogs("agent_ticket.hub", level="ERROR"):
            ticket = self.create()
            self.assertTrue(self.hub.wait_until_idle(timeout=5))
        current = self.hub.get_ticket(ticket.id)
        self.assertEqual((current.assignee, current.status), ("b", TicketStatus.DONE))
        self.assertEqual([a.created_by for a in self.hub.list_artifacts(ticket.id)], ["b"])
        self.assertEqual(self.hub.list_inbox("a"), [])
        self.assertEqual(self.hub.list_inbox("b"), [])
        self.assertEqual(
            [event.event_type for event in self.hub.list_events(ticket.id)],
            [
                EventType.CREATED, EventType.STATUS_CHANGED, EventType.ASSIGNED,
                EventType.ARTIFACT_ADDED, EventType.STATUS_CHANGED,
            ],
        )

    def test_active_handler_exception_still_fails_ticket(self):
        @self.hub.agent("a")
        def crash(ctx):
            ctx.comment("starting")
            raise RuntimeError("cannot parse")

        ticket = self.create()
        with self.assertLogs("agent_ticket.hub", level="ERROR"):
            self.hub.process_ticket(ticket.id)
        current = self.hub.get_ticket(ticket.id)
        self.assertEqual(current.status, TicketStatus.FAILED)
        self.assertIn("cannot parse", current.result_summary)
        self.assertEqual(self.hub.list_inbox("a"), [])
        self.assertEqual(self.hub.list_events(ticket.id)[-1].actor_id, "a")

    def test_reply_does_not_reactivate_turn_that_requested_input(self):
        ticket = self.create()
        seen = []

        @self.hub.agent("a")
        def worker(ctx):
            waiting = ctx.request_input("Approve?", target_id="owner")
            self.other.provide_input(
                ticket.id, actor_id="owner", reply="yes", approved=True,
                expected_version=waiting.version,
            )
            seen.append(ctx.ticket)
            ctx.resolve("late")

        with self.assertLogs("agent_ticket.hub", level="ERROR"):
            self.hub.process_ticket(ticket.id)
        self.assertEqual(seen[0].status, TicketStatus.IN_PROGRESS)
        self.assertEqual(self.hub.list_inbox("a"), seen)
        self.assertEqual(self.hub.list_events(ticket.id)[-1].event_type, EventType.INPUT_PROVIDED)

    def test_wrong_agent_cannot_use_current_version(self):
        ticket = self.hub.claim(self.create().id, actor_id="a")
        ctx = TicketContext(self.hub, ticket, "b")
        with self.assertRaises(ConcurrencyError):
            ctx.resolve("wrong agent")
        self.assertEqual(self.hub.get_ticket(ticket.id), ticket)

    def test_handoff_between_context_check_and_store_write(self):
        for method, operation in [
            ("append_event", lambda ctx: ctx.comment("late")),
            ("create_ticket", lambda ctx: ctx.spawn("late", "late")),
            ("add_artifact", lambda ctx: ctx.add_artifact("late", "late")),
            ("update_ticket", lambda ctx: ctx.request_input("late", target_id="owner")),
            ("complete_ticket", lambda ctx: ctx.resolve("late")),
        ]:
            with self.subTest(method=method):
                ticket = self.hub.claim(self.create().id, actor_id="a")
                ctx = TicketContext(self.hub, ticket, "a")
                write = getattr(self.hub.store, method)
                committed = []

                def interleave(*args, **kwargs):
                    current = self.other.assign(ticket.id, actor_id="owner", assignee_id="b")
                    committed.append((current, self.other.list_events(ticket.id)))
                    return write(*args, **kwargs)

                with patch.object(self.hub.store, method, interleave):
                    with self.assertRaises(ConcurrencyError):
                        operation(ctx)
                self.assert_unchanged(*committed[0], "b")
