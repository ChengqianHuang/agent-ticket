"""Acceptance gates are durable state, independent of the handler's last input."""
import tempfile
import unittest
from contextlib import closing
from dataclasses import replace
from pathlib import Path

from agent_ticket import (
    ConcurrencyError, EventType, TicketEvent, TicketHub, TicketPermissionError, TicketStatus,
)


class ApprovalTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = str(Path(directory.name) / "review.db")
        self.hub = h = TicketHub(db_path=self.path, auto_dispatch=False, durable=True)
        self.addCleanup(h.close)
        h.register_human("owner", "Owner")
        h.register_human("other", "Other")
        h.register_agent("author", "Author")
        h.register_agent("reviewer", "Reviewer")
        self.id = h.create_ticket("Patch", "Fix", created_by="owner", assignee="author").id
        h.claim(self.id, actor_id="author")

    def submit(self, **options):
        artifact = self.hub.add_artifact(self.id, actor_id="author", name="patch", content="diff")
        return self.hub.submit_review(
            self.id, actor_id="author", summary="ready", artifact_id=artifact.id,
            reviewer_id="reviewer", **options,
        )

    def ask(self, target="owner"):
        return self.hub.request_input(self.id, actor_id="reviewer", target_id=target, prompt="OK?")

    def reply(self, waiting, decision):
        return self.hub.provide_input(
            self.id, actor_id=waiting.waiting_for, expected_version=waiting.version,
            approved=decision, reply="response",
        )

    def assert_blocked(self, h):
        before = h.get_ticket(self.id)
        history = h.list_events(self.id)
        with self.assertRaises(TicketPermissionError):
            h.resolve(self.id, actor_id=before.assignee, expected_version=before.version, summary="done")
        self.assertEqual(h.get_ticket(self.id), before)
        self.assertEqual(history, h.list_events(self.id))

    def test_rejection_survives_restart_reassignment_and_plain_reply(self):
        self.submit()
        rejected = self.reply(self.ask(), False)
        self.assert_blocked(self.hub)
        self.hub.assign(self.id, actor_id="reviewer", assignee_id="author")
        self.reply(self.ask("other"), None)
        waiting = self.ask("other")
        with self.assertRaises(TicketPermissionError):
            self.reply(waiting, True)
        self.reply(waiting, None)
        with closing(TicketHub(db_path=self.path, auto_dispatch=False)) as reopened:
            self.assert_blocked(reopened)
            self.assertEqual(reopened.get_ticket(self.id).approver_id, "owner")
        self.assertEqual(rejected.status, TicketStatus.IN_REVIEW)
        approved = self.reply(self.ask(), True)
        done = self.hub.resolve(self.id, actor_id="author", expected_version=approved.version, summary="ok")
        self.assertEqual(done.accepted_artifact_id, rejected.review_artifact_id)

    def test_named_approver_and_new_round_require_positive_decision(self):
        self.submit(approver_id="owner")
        self.assert_blocked(self.hub)
        self.reply(self.ask(), None)
        self.assert_blocked(self.hub)
        first = self.ask()
        approved = self.reply(first, True)
        self.hub.request_changes(
            self.id, actor_id="reviewer", feedback="redo", expected_version=approved.version
        )
        with self.assertRaises(TicketPermissionError):
            self.hub.submit_review(self.id, actor_id="author", summary="swap", approver_id="other")
        second = self.submit()
        self.assertEqual(self.reply(first, True), second)
        self.assert_blocked(self.hub)
        with self.assertRaises(ConcurrencyError):
            self.reply(first, False)
        approved = self.reply(self.ask(), True)
        done = self.hub.resolve(self.id, actor_id="reviewer", expected_version=approved.version, summary="ok")
        self.assertEqual(done.accepted_artifact_id, second.review_artifact_id)

    def test_reviewer_cannot_bypass_rejection_from_handler(self):
        self.submit()
        rejected = self.reply(self.ask(), False)
        self.hub.register_agent("reviewer", "Reviewer", lambda ctx: ctx.resolve("bypass"))
        with self.assertLogs("agent_ticket.hub", level="ERROR"):
            self.assertEqual(self.hub.run_pending(), 1)
        self.assertEqual(self.hub.get_ticket(self.id), rejected)
        self.assertIsNone(rejected.accepted_artifact_id)

    def test_approved_work_still_belongs_to_current_reviewer(self):
        self.submit()
        approved = self.reply(self.ask(), True)
        self.assertTrue(approved.approval_granted)
        with self.assertRaises(TicketPermissionError):
            self.hub.resolve(self.id, actor_id="author", summary="ok", expected_version=approved.version)
        with self.assertRaises(TicketPermissionError):
            self.hub.request_changes(self.id, actor_id="other", feedback="edit", expected_version=approved.version)
        reassigned = self.hub.assign(self.id, actor_id="reviewer", assignee_id="other")
        done = self.hub.resolve(self.id, actor_id="other", summary="ok", expected_version=reassigned.version)
        self.assertEqual(done.accepted_artifact_id, approved.review_artifact_id)

    def test_atomic_store_checks_current_row_not_proposed_outcome(self):
        self.submit()
        rejected = self.reply(self.ask(), False)
        event = TicketEvent(
            id="forged", ticket_id=self.id, seq=0, actor_id="reviewer",
            event_type=EventType.STATUS_CHANGED,
            payload={"from": "in_review", "to": "done", "summary": "done"},
        )
        forged = replace(rejected, status=TicketStatus.DONE, result_summary="done", approver_id=None)
        for write in (self.hub.store.complete_ticket, self.hub.store.update_ticket):
            with self.assertRaises(TicketPermissionError):
                write(forged, expected_version=rejected.version, event=event)
        self.assertEqual(self.hub.get_ticket(self.id), rejected)

    def test_rejected_input_outside_review_allows_cancel_but_not_success(self):
        self.reply(self.ask(), False)
        self.assert_blocked(self.hub)
        self.hub.cancel(self.id, actor_id="owner", reason="declined")
