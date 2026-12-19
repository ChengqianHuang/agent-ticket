"""Run with the optional A2A extra. Core-only installs skip these cases."""
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from agent_ticket import (
    ConcurrencyError, EventType, IdempotencyConflict, TicketContext, TicketHub,
    TicketStatus, TicketValidationError,
)

HAS_A2A = importlib.util.find_spec("a2a") is not None
if HAS_A2A:
    from a2a.types import Artifact, Message, Part, Task, TaskState, TaskStatus
    from agent_ticket.a2a import A2AReview, task_links


@unittest.skipUnless(HAS_A2A, "install .[a2a]")
class AdapterTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / "tickets.db")
        self.hub = h = TicketHub(db_path=self.path, durable=True, auto_dispatch=False)
        self.addCleanup(h.close)
        h.register_agent("author", "Author")
        h.register_agent("reviewer", "Reviewer")
        h.register_human("owner", "Owner")
        t = h.create_ticket("Work", "Patch", assignee="author", created_by="owner")
        self.id = t.id
        h.claim(t.id, actor_id="author")
        self.adapter = A2AReview("peer", "reviewer", "owner")
        self.task = Task(
            id="a", context_id="thread", status=TaskStatus(state=TaskState.TASK_STATE_WORKING),
        )
        self.ctx = self.context()
        self.adapter.bind(self.ctx, self.task)

    def context(self):
        t = self.hub.get_ticket(self.id)
        return TicketContext(self.hub, t, agent_id=t.assignee)

    def complete(self):
        self.task.status.state = TaskState.TASK_STATE_COMPLETED
        self.task.artifacts.append(Artifact(artifact_id="output", name="file", parts=[Part(text="ok")]))

    def test_duplicate_question_and_recovered_result(self):
        self.adapter.bind(self.ctx, self.task)
        self.assertIsNone(self.adapter.apply(self.ctx, self.task))
        self.task.status.state = TaskState.TASK_STATE_INPUT_REQUIRED
        self.task.status.message.CopyFrom(Message(message_id="q1", parts=[Part(text="Limit?")]))
        waiting = self.adapter.apply(self.ctx, self.task)
        self.hub.provide_input(self.id, actor_id="owner", reply="500", expected_version=waiting.version)
        self.hub.close()
        self.hub = TicketHub(db_path=self.path, auto_dispatch=False)
        self.addCleanup(self.hub.close)
        current = self.context()
        self.assertIsNone(self.adapter.apply(current, self.task))
        prompts = [e for e in current.events if e.event_type == EventType.INPUT_REQUESTED]
        self.assertEqual(len(prompts), 1)
        self.complete()
        review = self.adapter.apply(current, self.task)
        self.assertEqual(review.status, TicketStatus.IN_REVIEW)
        self.assertIsNone(review.accepted_artifact_id)
        self.assertEqual(review.approver_id, "owner")
        with self.assertRaises(ConcurrencyError):
            self.adapter.apply(current, self.task)
        link, = task_links(current.artifacts)
        self.assertEqual((link.task_id, link.context_id, link.review_round), ("a", "thread", 1))
        self.assertEqual(len(current.artifacts), 2)
        self.assertEqual(json.loads(current.artifacts[-1].content)["artifact_id"], "output")

    def test_disconnect_after_result_before_submit_replays_one_artifact(self):
        self.complete()
        with patch.object(self.ctx, "submit_review", side_effect=ConnectionError):
            with self.assertRaises(ConnectionError):
                self.adapter.apply(self.ctx, self.task)
        self.task.artifacts[0].parts[0].text = "changed"
        with self.assertRaises(IdempotencyConflict):
            self.adapter.apply(self.ctx, self.task)
        self.task.artifacts[0].parts[0].text = "ok"
        self.adapter.apply(self.ctx, self.task)
        self.assertEqual(len(self.ctx.artifacts), 2)

    def test_rework_rejects_old_task_and_wrong_context_or_endpoint(self):
        self.complete()
        review = self.adapter.apply(self.ctx, self.task)
        self.hub.request_changes(self.id, actor_id="reviewer", feedback="redo", expected_version=review.version)
        ctx = self.context()
        with self.assertRaises(ConcurrencyError):
            self.adapter.bind(ctx, self.task)
        other = Task(id="b", context_id="other")
        with self.assertRaises(ConcurrencyError):
            self.adapter.bind(ctx, other)
        other.context_id = "thread"
        self.adapter.bind(ctx, other)
        with self.assertRaises(ConcurrencyError):
            self.adapter.apply(ctx, self.task)
        with self.assertRaises(ConcurrencyError):
            A2AReview("wrong", "reviewer", "owner").apply(ctx, other)
        self.assertEqual(len(ctx.artifacts), 3)

    def test_cancel_wins_against_late_delivery(self):
        self.complete()
        self.hub.cancel(self.id, actor_id="owner", reason="stop")
        with self.assertRaises(ConcurrencyError):
            self.adapter.apply(self.ctx, self.task)
        self.assertEqual(len(self.ctx.artifacts), 1)
        self.assertEqual(self.ctx.ticket.status, TicketStatus.CANCELLED)

    def test_no_implicit_success_for_errors_or_unsupported_output(self):
        for state in (TaskState.TASK_STATE_CANCELED, TaskState.TASK_STATE_FAILED,
                      TaskState.TASK_STATE_AUTH_REQUIRED, TaskState.TASK_STATE_REJECTED):
            self.task.status.state = state
            self.assertIsNone(self.adapter.apply(self.ctx, self.task))
        self.complete()
        self.task.artifacts[0].parts[0].url = "https://example.org/file"
        with self.assertRaises(TicketValidationError):
            self.adapter.apply(self.ctx, self.task)
        self.assertEqual(len(self.ctx.artifacts), 1)


@unittest.skipUnless(
    HAS_A2A and all(importlib.util.find_spec(p) for p in ("starlette", "sse_starlette", "aiosqlite", "sqlalchemy")),
    "install .[a2a-demo]",
)
class ComparisonTests(unittest.TestCase):
    def test_jsonrpc_rejection_restart_and_revision(self):
        subprocess.run(
            [sys.executable, "-m", "examples.a2a_review"], check=True,
            cwd=Path(__file__).resolve().parents[1], timeout=75,
        )
