"""Comprehensive tests for agent-ticket SDK, guardrails, persistence, Web UI, and CLI."""

from __future__ import annotations

import json
import runpy
import sys
import tempfile
import unittest
import urllib.request
from io import StringIO
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from agent_ticket import (
    ConcurrencyError,
    EventType,
    GuardrailError,
    InvalidTransitionError,
    TERMINAL_STATUSES,
    TicketContext,
    TicketHub,
    TicketPermissionError,
    TicketStatus,
)
from agent_ticket.cli import main as cli_main


class TestTicketSDK(unittest.TestCase):
    def test_state_machine_and_review_flow(self) -> None:
        hub = TicketHub(auto_dispatch=False)
        try:
            hub.register_human("alice", "Alice")
            hub.register_agent("coder", "Coder")
            hub.register_agent("reviewer", "Reviewer")

            t = hub.create_ticket("Build feature", "Write module", created_by="alice", assignee="coder")
            self.assertEqual(t.status, TicketStatus.OPEN)

            with self.assertRaises(InvalidTransitionError):
                hub.resolve(t.id, actor_id="coder", summary="skip start")

            t = hub.claim(t.id, actor_id="coder")
            self.assertEqual(t.status, TicketStatus.IN_PROGRESS)

            t = hub.submit_review(t.id, actor_id="coder", summary="Ready", reviewer_id="reviewer")
            self.assertEqual(t.status, TicketStatus.IN_REVIEW)
            self.assertEqual(t.assignee, "reviewer")

            t = hub.request_changes(
                t.id, actor_id="reviewer", feedback="Add edge-case guard", assignee_id="coder"
            )
            self.assertEqual(t.status, TicketStatus.IN_PROGRESS)
            self.assertEqual(t.assignee, "coder")

            t = hub.resolve(t.id, actor_id="coder", summary="Fixed and done")
            self.assertEqual(t.status, TicketStatus.DONE)

            with self.assertRaises(InvalidTransitionError):
                hub.assign(t.id, assignee_id="reviewer", actor_id="alice")
        finally:
            hub.close()

    def test_guardrails_depth_hops_ttl_and_optimistic_lock(self) -> None:
        hub = TicketHub(auto_dispatch=False, default_max_depth=1, default_max_hops=2)
        try:
            hub.register_human("alice", "Alice", set_as_default_escalation=True)
            hub.register_agent("a", "Agent A")
            hub.register_agent("b", "Agent B")

            # Depth guardrail
            root = hub.create_ticket("Root", "d0", created_by="alice", assignee="a")
            child = hub.spawn_subticket(root.id, title="Child", goal="d1", created_by="a")
            with self.assertRaises(GuardrailError):
                hub.spawn_subticket(child.id, title="Too deep", goal="d2", created_by="a")

            # Hops guardrail -> escalates to alice
            t = hub.create_ticket("Hops", "bounce", created_by="alice", assignee="a")
            t = hub.assign(t.id, assignee_id="b", actor_id="a")
            t = hub.assign(t.id, assignee_id="a", actor_id="b")
            t = hub.assign(t.id, assignee_id="b", actor_id="a")
            self.assertEqual(t.status, TicketStatus.WAITING_INPUT)
            self.assertEqual(t.waiting_for, "alice")
            events = hub.list_events(t.id)
            self.assertEqual(events[-1].event_type, EventType.ESCALATED)

            # TTL guardrail -> escalates expired tickets
            exp = hub.create_ticket("SLA", "expire now", created_by="alice", assignee="a", ttl_seconds=0)
            escalated = hub.check_expired_tickets()
            self.assertEqual([x.id for x in escalated], [exp.id])
            self.assertEqual(hub.get_ticket(exp.id).status, TicketStatus.WAITING_INPUT)

            # Optimistic lock conflict
            fresh = hub.create_ticket("Lock", "version check", created_by="alice", assignee="a")
            v = fresh.version
            hub.assign(fresh.id, assignee_id="b", actor_id="alice", expected_version=v)
            with self.assertRaises(ConcurrencyError):
                hub.assign(fresh.id, assignee_id="a", actor_id="b", expected_version=v)
        finally:
            hub.close()

    def test_cross_process_persistence_and_hitl_resume(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "tickets.db")

            def register_agents(hub: TicketHub) -> None:
                hub.register_human("alice", "Alice")
                hub.register_human("bob", "Bob")

                @hub.agent("worker", "Worker Agent")
                def worker(ctx: TicketContext) -> None:
                    if ctx.last_input is None:
                        ctx.request_input("Approve change?", target_id="alice")
                        return
                    if ctx.last_input.get("approved"):
                        ctx.add_artifact("result.txt", "applied")
                        ctx.resolve("Approved and completed")
                    else:
                        ctx.fail("Rejected by human")

            # Process 1: create ticket, agent pauses waiting for alice, then shut down
            hub1 = TicketHub(db_path=db_path)
            register_agents(hub1)
            t = hub1.create_ticket("Deploy", "Deploy v2", created_by="alice", assignee="worker")
            paused = hub1.wait_for_ticket(t.id, statuses={TicketStatus.WAITING_INPUT}, timeout=5.0)
            self.assertIsNotNone(paused)
            self.assertEqual(paused.status, TicketStatus.WAITING_INPUT)
            self.assertEqual(paused.waiting_for, "alice")
            hub1.close()

            # Process 2: reopen from same SQLite DB, test wrong actor permission & valid resume
            hub2 = TicketHub(db_path=db_path)
            try:
                register_agents(hub2)
                inbox_alice = hub2.list_inbox("alice")
                self.assertEqual([x.id for x in inbox_alice], [t.id])

                with self.assertRaises(TicketPermissionError):
                    hub2.provide_input(t.id, actor_id="bob", reply="hijack", approved=True, expected_version=paused.version)

                hub2.provide_input(t.id, actor_id="alice", reply="Ship it", approved=True, expected_version=paused.version)
                done = hub2.wait_for_ticket(t.id, statuses=TERMINAL_STATUSES, timeout=5.0)
                self.assertIsNotNone(done)
                self.assertEqual(done.status, TicketStatus.DONE)
                self.assertEqual(len(hub2.list_artifacts(t.id)), 1)
            finally:
                hub2.close()

    def test_parent_child_wake_and_web_ui_api(self) -> None:
        hub = TicketHub()
        server_info = None
        try:
            hub.register_human("alice", "Alice")

            @hub.agent("lead", "Lead Agent")
            def lead(ctx: TicketContext) -> None:
                children = ctx.children
                if not children:
                    ctx.spawn("Subtask", "Do work", assignee="sub")
                    return
                if children[0].status == TicketStatus.DONE:
                    ctx.resolve(f"Merged {children[0].id}")

            @hub.agent("sub", "Sub Agent")
            def sub(ctx: TicketContext) -> None:
                if ctx.last_input is None:
                    ctx.request_input("Need confirmation", target_id="alice")
                    return
                ctx.resolve("Subtask finished")

            server_info = hub.serve_ui(port=0, background=True)
            server, base_url = server_info

            # Fetch HTML page
            with urllib.request.urlopen(f"{base_url}/") as resp:
                self.assertEqual(resp.status, 200)
                html = resp.read().decode("utf-8")
                self.assertIn("agent-ticket Collaboration Console", html)

            # Create ticket via Web API
            req = urllib.request.Request(
                f"{base_url}/api/tickets",
                data=json.dumps(
                    {
                        "title": "API Ticket",
                        "goal": "Test via HTTP",
                        "created_by": "alice",
                        "assignee": "lead",
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req) as resp:
                self.assertEqual(resp.status, 201)
                root_id = json.loads(resp.read().decode("utf-8"))["ticket"]["id"]

            hub.wait_until_idle(timeout=5.0)
            inbox = hub.list_inbox("alice")
            self.assertEqual(len(inbox), 1)
            waiting_id = inbox[0].id

            # Approve child ticket via Web API
            approve_req = urllib.request.Request(
                f"{base_url}/api/tickets/{waiting_id}/provide_input",
                data=json.dumps({"actor_id": "alice", "reply": "OK", "approved": True, "expected_version": inbox[0].version}).encode(
                    "utf-8"
                ),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(approve_req) as resp:
                self.assertEqual(resp.status, 200)

            final = hub.wait_for_ticket(root_id, statuses=TERMINAL_STATUSES, timeout=5.0)
            self.assertIsNotNone(final)
            self.assertEqual(final.status, TicketStatus.DONE)

            with urllib.request.urlopen(f"{base_url}/api/tickets/{root_id}") as resp:
                detail = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(len(detail["children"]), 1)
                self.assertEqual(detail["ticket"]["status"], "done")
        finally:
            if server_info is not None:
                server, _ = server_info
                server.shutdown()
                server.server_close()
            hub.close()

    def test_reply_replay_cannot_answer_next_prompt(self) -> None:
        hub = TicketHub(auto_dispatch=False)
        self.addCleanup(hub.close)
        hub.register_human("alice", "Alice")
        t = hub.create_ticket("Deploy", "Release", created_by="alice")
        first = hub.request_input(t.id, actor_id="alice", target_id="alice", prompt="Stage?")
        reply = dict(actor_id="alice", expected_version=first.version, reply="yes", approved=True)
        with patch.object(hub, "_maybe_dispatch") as dispatch:
            hub.provide_input(t.id, **reply)
            second = hub.request_input(t.id, actor_id="alice", target_id="alice", prompt="Publish?")
            self.assertEqual(hub.provide_input(t.id, **reply), second)
            with self.assertRaises(ConcurrencyError):
                hub.provide_input(t.id, **{**reply, "reply": "changed"})
            dispatch.assert_called_once_with(t.id)
        events = hub.list_events(t.id)
        self.assertEqual(sum(e.event_type == EventType.INPUT_PROVIDED for e in events), 1)
        self.assertEqual(hub.get_ticket(t.id), second)

    def test_async_handler_rejected_and_disguised_coroutine_fails(self) -> None:
        hub = TicketHub()
        self.addCleanup(hub.close)

        async def worker(ctx):
            ctx.resolve("done")

        with self.assertRaisesRegex(TypeError, "synchronous"):
            hub.agent("worker")(worker)
        self.assertIsNone(hub.get_participant("worker"))
        hub.register_agent("wrapped", "Wrapped", lambda ctx: worker(ctx))
        with self.assertLogs("agent_ticket.hub", level="ERROR"):
            t = hub.create_ticket("Run", "Run", created_by="wrapped", assignee="wrapped")
            self.assertTrue(hub.wait_until_idle())
        self.assertEqual(hub.get_ticket(t.id).status, TicketStatus.FAILED)

    def test_demo_resumes_legacy_patch_without_matching_its_title(self) -> None:
        demo = runpy.run_path(str(ROOT / "examples" / "01_human_agent_loop.py"))
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "demo.db")
            seed = TicketHub(db_path=path, auto_dispatch=False)
            try:
                seed.register_agent("triage", "Coordinator")
                seed.register_agent("coder", "Coder")
                root = seed.create_ticket("Release", "Review patch", created_by="triage", assignee="triage")
                patch_ticket = seed.spawn_subticket(
                    root.id, title="Custom title", goal="Prepare patch", created_by="triage",
                    assignee="coder", context={"to_qps": 500},
                )
                seed.claim(patch_ticket.id, actor_id="coder")
            finally:
                seed.close()
            hub = demo["build_demo_hub"](path)
            try:
                hub.process_ticket(patch_ticket.id)
                prompt = hub.list_inbox("alice")[0]
                hub.provide_input(prompt.id, actor_id="alice", reply="Tell me more",
                                  expected_version=prompt.version)
                self.assertTrue(hub.wait_until_idle())
                prompt = hub.list_inbox("alice")[0]
                self.assertEqual(hub.list_artifacts(prompt.id), [])
                hub.provide_input(prompt.id, actor_id="alice", reply="Proceed", approved=True,
                                  expected_version=prompt.version)
                self.assertTrue(hub.wait_until_idle())
                self.assertEqual(hub.get_ticket(root.id).status, TicketStatus.DONE)
                self.assertEqual(len(hub.list_tickets(parent_id=root.id)), 2)
            finally:
                hub.close()

    def test_cli_smoke(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "cli.db")
            hub = TicketHub(db_path=db_path, auto_dispatch=False)
            hub.register_human("alice", "Alice")
            hub.register_agent("bot", "Bot")
            t = hub.create_ticket("CLI Test", "Check CLI", created_by="alice", assignee="bot")
            hub.claim(t.id, actor_id="bot")
            prompt = hub.request_input(t.id, actor_id="bot", prompt="Confirm?", target_id="alice")
            hub.close()

            buf = StringIO()
            with patch("sys.stdout", buf):
                rc1 = cli_main(["--db", db_path, "inbox", "alice"])
                rc2 = cli_main(["--db", db_path, "reply", t.id, "--by", "alice", "--approve", "--reply", "yes", "--expected-version", str(prompt.version)])
                rc3 = cli_main(["--db", db_path, "show", t.id])

            self.assertEqual((rc1, rc2, rc3), (0, 0, 0))
            out = buf.getvalue()
            self.assertIn(t.id, out)
            self.assertIn("in_progress", out)


if __name__ == "__main__":
    unittest.main()
