"""Revision-aware reviews, policy boundaries and explicit child joins."""

import io
import json
import subprocess
import sys
import tempfile
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr
from pathlib import Path

from agent_ticket import (
    Action,
    ConcurrencyError,
    EventType,
    ExecutionStatus,
    TicketHub,
    TicketPermissionError,
    TicketStatus,
)
from agent_ticket.cli import main


class ReviewTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = str(Path(directory.name) / "review.db")
        self.hub = TicketHub(db_path=self.path, durable=True, auto_dispatch=False)
        self.addCleanup(self.hub.close)
        for participant in ("author", "reviewer", "backup"):
            self.hub.register_agent(participant, participant)
        self.hub.register_human("owner", "Owner")

    def ticket(self):
        return self.hub.create_ticket("Work", "Deliver", created_by="owner", assignee="author")

    def test_two_revisions_offline_approval_and_acceptance_after_restart(self):
        hub = self.hub
        parent = self.ticket()
        hub.register_agent("author", "Author", lambda ctx: None)
        hub.process_ticket(parent.id)
        child = hub.spawn_subticket(
            parent.id, created_by="author", title="patch", goal="review", assignee="author"
        )

        @hub.agent("author")
        def author(ctx):
            revision = ctx.ticket.review_revision + 1
            artifact = ctx.add_artifact("patch", str(revision), key=f"patch-{revision}")
            ctx.submit_review("ready", reviewer_id="reviewer", artifact_id=artifact.id)

        @hub.agent("reviewer")
        def reviewer(ctx):
            if ctx.ticket.review_revision == 1:
                ctx.request_changes("revise")
            else:
                ctx.request_input("Approve revision 2?", target_id="owner")

        hub.run_pending()
        (first,) = hub.list_inbox("reviewer")
        self.assertEqual(first.submitter_id, "author")
        hub.run_pending()
        self.assertEqual(hub.get_ticket(child.id).assignee, "author")
        hub.run_pending()
        (second,) = hub.list_inbox("reviewer")
        self.assertEqual(second.review_revision, 2)
        self.assertNotEqual(first.review_artifact_id, second.review_artifact_id)
        with self.assertRaises(ConcurrencyError):
            hub.resolve(child.id, actor_id="reviewer", summary="late", expected_version=first.version)
        hub.run_pending()
        (waiting,) = hub.list_inbox("owner")
        self.assertTrue(waiting.review_suspended)
        hub.close()
        subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "agent_ticket",
                "--db",
                self.path,
                "reply",
                waiting.id,
                "--by",
                "owner",
                "--reply",
                "yes",
                "--approve",
                "--expected-version",
                str(waiting.version),
            ],
            check=True,
            timeout=10,
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
        )
        with closing(TicketHub(db_path=self.path, auto_dispatch=False)) as worker:
            (resumed,) = worker.list_inbox("reviewer")
            self.assertEqual(resumed.status, TicketStatus.IN_REVIEW)
            self.assertEqual(resumed.review_artifact_id, second.review_artifact_id)

            @worker.agent("reviewer")
            def accept(ctx):
                if ctx.last_input["approved"]:
                    ctx.resolve("accepted")

            worker.run_pending()
            final = worker.get_ticket(child.id)
            self.assertEqual(final.accepted_artifact_id, second.review_artifact_id)
            self.assertEqual([a.revision for a in worker.list_artifacts(child.id)], [1, 2])
            history = worker.list_events(child.id)
            self.assertEqual([e.seq for e in history], list(range(1, len(history) + 1)))
            executions = worker.list_executions(child.id)
            self.assertEqual(len(executions), 5)
            for turn in executions:
                self.assertEqual(turn.status, ExecutionStatus.SUCCEEDED)
                self.assertEqual(worker.list_attempts(turn.id)[0].outcome, "succeeded")
            self.assertEqual(worker.list_events(parent.id)[-1].event_type, EventType.CHILD_COMPLETED)
            self.assertEqual(worker.list_executions(parent.id)[-1].status, ExecutionStatus.PENDING)

    def test_new_revision_fences_approval_even_without_ticket_version_change(self):
        hub = self.hub
        ticket = self.ticket()
        hub.claim(ticket.id, actor_id="author")
        original = hub.add_artifact(ticket.id, actor_id="author", name="x", content="1")
        review = hub.submit_review(ticket.id, actor_id="author", reviewer_id="reviewer", summary="first")
        self.assertEqual(review.review_artifact_id, original.id)
        with closing(TicketHub(db_path=self.path, auto_dispatch=False)) as second:
            second.add_artifact(ticket.id, actor_id="author", name="x", content="2")
        with self.assertRaises(ConcurrencyError):
            hub.resolve(ticket.id, actor_id="reviewer", summary="late", expected_version=review.version)
        waiting = hub.request_input(ticket.id, actor_id="reviewer", target_id="owner", prompt="?")
        with self.assertRaises(ConcurrencyError):
            hub.provide_input(
                ticket.id, actor_id="owner", reply="yes", approved=True, expected_version=waiting.version
            )
        self.assertEqual(hub.get_ticket(ticket.id), waiting)
        resumed = hub.provide_input(
            ticket.id, actor_id="owner", reply="no", approved=False, expected_version=waiting.version
        )
        changed = hub.request_changes(
            ticket.id,
            actor_id="reviewer",
            feedback="revise",
            assignee_id="backup",
            expected_version=resumed.version,
        )
        self.assertEqual(changed.assignee, "backup")
        with self.assertRaises(ConcurrencyError):
            hub.submit_review(ticket.id, actor_id="backup", summary="stale", artifact_id=original.id)

    def test_policy_denies_sdk_automatic_claim_cli_and_http_before_writes(self):
        ticket = self.ticket()
        denied = []

        def policy(action, actor, snapshot, target):
            denied.append(action)
            return False

        hub = TicketHub(db_path=self.path, auto_dispatch=False, policy=policy)
        self.addCleanup(hub.close)
        hub.register_agent("author", "Author", lambda ctx: None)
        for call in (
            hub.run_pending,
            lambda: hub.claim(ticket.id, actor_id="author"),
            lambda: hub.assign(ticket.id, actor_id="author", assignee_id="backup"),
            lambda: hub.cancel(ticket.id, actor_id="owner"),
            lambda: hub.escalate(ticket.id, actor_id="author", reason="test"),
        ):
            with self.assertRaises(TicketPermissionError):
                call()
        self.assertEqual(hub.get_ticket(ticket.id), ticket)
        self.hub.claim(ticket.id, actor_id="author")
        with self.assertRaises(TicketPermissionError):
            hub.submit_review(ticket.id, actor_id="author", summary="review")
        waiting = self.hub.request_input(ticket.id, actor_id="author", target_id="owner", prompt="?")
        before = hub.list_events(ticket.id)
        with redirect_stderr(io.StringIO()):
            result = main(
                [
                    "--db",
                    self.path,
                    "reply",
                    ticket.id,
                    "--by",
                    "owner",
                    "--reply",
                    "no",
                    "--expected-version",
                    str(waiting.version),
                ],
                policy=policy,
            )
        self.assertEqual(result, 1)
        server, url = hub.serve_ui(port=0, background=True)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        request = urllib.request.Request(
            f"{url}/api/tickets/{ticket.id}/cancel", data=json.dumps({"actor_id": "owner"}).encode()
        )
        with self.assertRaises(urllib.error.HTTPError) as error:
            urllib.request.urlopen(request, timeout=5).close()
        with error.exception as response:
            self.assertEqual(response.code, 403)
        self.assertIn(Action.PROVIDE_INPUT, denied)
        self.assertEqual(hub.list_events(ticket.id), before)

    def test_keyed_children_parallel_completion_and_partial_failure(self):
        parent = self.ticket()
        groups = []

        @self.hub.agent("author")
        def coordinator(ctx):
            children = [ctx.spawn("same", "work", assignee="owner", key=str(i)) for i in range(3)]
            ready = ctx.wait_for_children(*(c.id for c in children))
            if ready is None:
                return
            groups.append({t.status for t in ready})
            ctx.fail("incomplete")

        self.hub.run_pending()
        children = self.hub.list_tickets(parent_id=parent.id)
        self.hub.cancel(children[0].id, actor_id="owner")
        self.hub.run_pending()
        self.assertEqual(groups, [])

        def complete(child, failure):
            with closing(TicketHub(db_path=self.path, auto_dispatch=False)) as producer:
                producer.claim(child.id, actor_id="owner")
                if failure:
                    producer.fail(child.id, actor_id="owner", reason="failed")
                else:
                    producer.resolve(child.id, actor_id="owner", summary="ok")

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(complete, children[1:], [True, False]))
        self.assertEqual(self.hub.run_pending(), 1)
        self.assertEqual(groups, [{TicketStatus.FAILED, TicketStatus.DONE, TicketStatus.CANCELLED}])
        self.assertEqual(len(self.hub.list_tickets(parent_id=parent.id)), 3)
        self.assertEqual(self.hub.get_ticket(parent.id).status, TicketStatus.FAILED)
        self.assertEqual(self.hub.run_pending(), 0)
