"""Public command invariants shared by local handlers, the CLI and HTTP clients."""

import json
import tempfile
import unittest
import urllib.error
import urllib.request
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

from agent_ticket import (
    ConcurrencyError,
    EscalationError,
    EventType,
    GuardrailError,
    InvalidTransitionError,
    NotFoundError,
    TicketHub,
    TicketStatus,
    TicketValidationError,
)


class TicketBoundaryTests(unittest.TestCase):
    def setUp(self):
        self.hub = TicketHub(auto_dispatch=False)
        self.addCleanup(self.hub.close)
        self.hub.register_human("alice", "Alice")
        self.hub.register_agent("a", "A")
        self.hub.register_agent("b", "B")

    def create(self, **options):
        return self.hub.create_ticket("Patch", "Review", created_by="alice", assignee="a", **options)

    def ask(self, ticket):
        return self.hub.request_input(ticket.id, actor_id="a", target_id="alice", prompt="Approve?")

    def test_repeated_terminal_commands_leave_both_histories_intact(self):
        for command, field in [(self.hub.resolve, "summary"), (self.hub.fail, "reason"),
                               (self.hub.cancel, "reason")]:
            with self.subTest(command=command.__name__):
                parent = self.create()
                child = self.create(parent_id=parent.id)
                self.hub.claim(child.id, actor_id="a")
                final = command(child.id, actor_id="a", **{field: "first"})
                history = self.hub.list_events(child.id)
                parent_history = self.hub.list_events(parent.id)
                with self.assertRaises(InvalidTransitionError):
                    command(child.id, actor_id="a", **{field: "second"})
                self.assertEqual(self.hub.get_ticket(child.id), final)
                self.assertEqual(self.hub.list_events(child.id), history)
                self.assertEqual(self.hub.list_events(parent.id), parent_history)

    def test_replay_after_completion_is_read_only(self):
        waiting = self.ask(self.create())
        args = dict(actor_id="alice", approved=True, reply="yes", expected_version=waiting.version)
        self.hub.provide_input(waiting.id, **args)
        final = self.hub.resolve(waiting.id, actor_id="a", summary="done")
        history = self.hub.list_events(waiting.id)
        with patch.object(self.hub, "_maybe_dispatch") as dispatch:
            self.assertEqual(self.hub.provide_input(waiting.id, **args), final)
            with self.assertRaises(ConcurrencyError):
                self.hub.provide_input(waiting.id, **{**args, "approved": False})
            dispatch.assert_not_called()
        self.assertEqual(self.hub.list_events(waiting.id), history)

    def test_waiting_assignment_preserves_question_and_requires_fresh_version(self):
        waiting = self.ask(self.create(max_hops=1))
        with patch.object(self.hub, "_maybe_dispatch") as dispatch:
            updated = self.hub.assign(waiting.id, actor_id="alice", assignee_id="b")
            self.assertEqual(updated.status, TicketStatus.WAITING_INPUT)
            self.assertEqual(updated.pending_prompt, waiting.pending_prompt)
            self.assertEqual(self.hub.list_inbox("alice"), [updated])
            self.assertEqual(self.hub.list_inbox("b"), [])
            history = self.hub.list_events(waiting.id)
            with self.assertRaises(InvalidTransitionError):
                self.hub.request_input(waiting.id, actor_id="b", target_id="a", prompt="Replace")
            with self.assertRaises(InvalidTransitionError):
                self.hub.escalate(waiting.id, actor_id="b", reason="Replace")
            with self.assertRaises(GuardrailError):
                self.hub.assign(waiting.id, actor_id="alice", assignee_id="a")
            with self.assertRaises(ConcurrencyError):
                self.hub.provide_input(
                    waiting.id, actor_id="alice", reply="old", expected_version=waiting.version
                )
            self.assertEqual(self.hub.list_events(waiting.id), history)
            dispatch.assert_not_called()
            resumed = self.hub.provide_input(
                waiting.id, actor_id="alice", reply="ok", expected_version=updated.version
            )
            dispatch.assert_called_once_with(waiting.id)
        self.assertEqual(self.hub.list_inbox("b"), [resumed])

    def test_reassign_during_review_but_reject_second_submission(self):
        ticket = self.create()
        self.hub.claim(ticket.id, actor_id="a")
        self.hub.submit_review(ticket.id, actor_id="a", summary="ready", reviewer_id="b")
        reassigned = self.hub.assign(ticket.id, actor_id="b", assignee_id="alice")
        self.assertEqual(reassigned.status, TicketStatus.IN_REVIEW)
        with self.assertRaises(InvalidTransitionError):
            self.hub.submit_review(ticket.id, actor_id="a", summary="overwritten")
        self.assertEqual(self.hub.get_ticket(ticket.id), reassigned)

    def test_invalid_defaults_or_version_cannot_bypass_checks(self):
        for options in ({"default_max_depth": False}, {"default_max_hops": -1}, {"max_workers": 0}):
            with self.subTest(options=options), self.assertRaises(TicketValidationError):
                TicketHub(**options)
        with self.assertRaises(TicketValidationError):
            self.create(wake_parent_on_done="false")
        ticket = self.create()
        for version in (True, 1.0):
            with self.subTest(version=version), self.assertRaises(ConcurrencyError):
                self.hub.claim(ticket.id, actor_id="a", expected_version=version)
        self.assertEqual(self.hub.get_ticket(ticket.id), ticket)

    def test_limits_are_nonnegative_integers_and_children_cannot_relax_them(self):
        for field in ("max_depth", "max_hops", "ttl_seconds"):
            for value in (-1, True, 1.5, "1", 2**64):
                with self.subTest(field=field, value=value), self.assertRaises(TicketValidationError):
                    self.create(**{field: value})
        with self.assertRaises(TicketValidationError):
            self.create(ttl_seconds=10**12)
        self.assertEqual(self.hub.list_tickets(), [])
        parent = self.create(max_depth=2, max_hops=1)
        for options in ({"max_depth": 3}, {"max_hops": 2}):
            with self.assertRaises(GuardrailError):
                self.create(parent_id=parent.id, **options)
        child = self.create(parent_id=parent.id, max_depth=1, max_hops=0)
        self.assertEqual((child.max_depth, child.max_hops), (1, 0))
        with self.assertRaises(GuardrailError):
            self.create(parent_id=child.id, max_depth=2)
        self.assertEqual(self.hub.list_tickets(parent_id=parent.id), [child])

    def test_reject_invalid_approval_before_writing_or_replaying(self):
        waiting = self.ask(self.create())
        args = dict(actor_id="alice", reply="ok", expected_version=waiting.version)
        for decision in (1, 0, "false", "true", [], {}):
            with self.subTest(decision=decision), self.assertRaises(TicketValidationError):
                self.hub.provide_input(waiting.id, approved=decision, **args)
        self.assertEqual(self.hub.get_ticket(waiting.id), waiting)
        self.hub.provide_input(waiting.id, approved=True, **args)
        with self.assertRaises(TicketValidationError):
            self.hub.provide_input(waiting.id, approved=1, **args)

    def test_http_rejects_string_approval_without_consuming_prompt(self):
        waiting = self.ask(self.create())
        server, url = self.hub.serve_ui(port=0, background=True)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        body = dict(actor_id="alice", reply="no", approved="false", expected_version=waiting.version)
        request = urllib.request.Request(
            f"{url}/api/tickets/{waiting.id}/provide_input",
            data=json.dumps(body).encode(), headers={"Content-Type": "application/json"},
        )
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(request, timeout=5).close()
        with caught.exception as error:
            self.assertEqual(error.code, 400)
            self.assertIn("approved", json.load(error)["error"])
        self.assertEqual(self.hub.get_ticket(waiting.id), waiting)

    def test_reply_consumes_expired_deadline_but_preserves_future_deadline(self):
        expired = self.create(ttl_seconds=0)
        waiting, = self.hub.check_expired_tickets()
        resumed = self.hub.provide_input(
            expired.id, actor_id="alice", reply="continue", expected_version=waiting.version
        )
        self.assertIsNone(resumed.expires_at)
        self.assertEqual(resumed.ttl_seconds, 0)
        self.assertEqual(self.hub.check_expired_tickets(), [])
        future = self.ask(self.create(ttl_seconds=3600))
        resumed = self.hub.provide_input(
            future.id, actor_id="alice", reply="continue", expected_version=future.version
        )
        self.assertEqual(resumed.expires_at, future.expires_at)

    def test_expiry_reports_all_failures_and_keeps_successes(self):
        unknown = self.create(ttl_seconds=0, escalation_target="missing")
        bot = self.create(ttl_seconds=0, escalation_target="b")
        valid = self.create(ttl_seconds=0)
        with self.assertRaises(EscalationError) as caught:
            self.hub.check_expired_tickets()
        self.assertEqual(set(caught.exception.failures), {unknown.id, bot.id})
        self.assertIsInstance(caught.exception.failures[unknown.id], NotFoundError)
        self.assertIsInstance(caught.exception.failures[bot.id], GuardrailError)
        self.assertEqual([t.id for t in caught.exception.escalated], [valid.id])
        self.assertEqual(self.hub.get_ticket(unknown.id), unknown)
        self.assertEqual(self.hub.get_ticket(bot.id), bot)
        self.assertEqual(self.hub.get_ticket(valid.id).waiting_for, "alice")

    def test_expiry_can_retry_after_a_human_registers(self):
        hub = TicketHub(auto_dispatch=False)
        self.addCleanup(hub.close)
        hub.register_agent("bot", "Bot")
        ticket = hub.create_ticket("Run", "Check", created_by="bot", ttl_seconds=0)
        with self.assertRaises(EscalationError) as caught:
            hub.check_expired_tickets()
        self.assertIsInstance(caught.exception.failures[ticket.id], GuardrailError)
        self.assertEqual(caught.exception.escalated, [])
        hub.register_human("human", "Human")
        waiting, = hub.check_expired_tickets()
        self.assertEqual(waiting.waiting_for, "human")
        self.assertEqual(hub.check_expired_tickets(), [])

    def test_expiry_skips_stale_snapshot_and_reports_review_block(self):
        stale = self.create(ttl_seconds=0)
        review = self.create(ttl_seconds=0)
        self.hub.claim(review.id, actor_id="a")
        review = self.hub.submit_review(review.id, actor_id="a", summary="ready")
        closed = self.hub.cancel(stale.id, actor_id="a")
        with patch.object(self.hub.store, "list_expired_tickets", return_value=[stale, review]):
            with self.assertRaises(EscalationError) as caught:
                self.hub.check_expired_tickets()
        self.assertEqual(list(caught.exception.failures), [review.id])
        self.assertIsInstance(caught.exception.failures[review.id], InvalidTransitionError)
        self.assertEqual(self.hub.get_ticket(stale.id), closed)
        self.assertEqual(self.hub.get_ticket(review.id), review)

    def test_reply_after_ordinary_wait_also_consumes_expired_deadline(self):
        waiting = self.ask(self.create(ttl_seconds=0))
        self.assertEqual(self.hub.check_expired_tickets(), [])
        resumed = self.hub.provide_input(
            waiting.id, actor_id="alice", reply="ok", expected_version=waiting.version
        )
        self.assertIsNone(resumed.expires_at)
        self.assertEqual(self.hub.check_expired_tickets(), [])

    def test_new_identifiers_and_legacy_ticket_reopen(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "legacy.db")
            seed = TicketHub(db_path=path, auto_dispatch=False)
            try:
                seed.register_human("alice", "Alice")
                parent = self.create()
                legacy = replace(parent, id="tkt_1234abcd", assignee="alice")
                event = replace(self.hub.list_events(parent.id)[0], id="evt_123456789abc",
                                ticket_id=legacy.id, actor_id="alice")
                seed.store.create_ticket(legacy, event)
            finally:
                seed.close()
            hub = TicketHub(db_path=path, auto_dispatch=False)
            try:
                child = hub.spawn_subticket(legacy.id, title="Child", goal="Work", created_by="alice")
                hub.claim(child.id, actor_id="alice")
                hub.comment(child.id, actor_id="alice", text="note")
                artifact = hub.add_artifact(child.id, actor_id="alice", name="file", content="ok")
                hub.resolve(child.id, actor_id="alice", summary="done")
                self.assertEqual(hub.get_ticket(legacy.id), legacy)
                events = hub.list_events(child.id) + hub.list_events(legacy.id)[1:]
                self.assertEqual(events[-1].event_type, EventType.CHILD_COMPLETED)
                for identifier in [child.id, artifact.id, *(e.id for e in events)]:
                    prefix, value = identifier.split("_")
                    self.assertIn(prefix, ("tkt", "art", "evt"))
                    self.assertEqual(len(value), 32)
                    self.assertEqual(UUID(hex=value).version, 4)
            finally:
                hub.close()
