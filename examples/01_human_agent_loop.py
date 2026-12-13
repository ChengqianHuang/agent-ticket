"""End-to-end demo: Human -> Triage Agent -> Coder Agent -> Human Approval -> Reviewer Agent.

Run modes:
  python3 examples/01_human_agent_loop.py                # Interactive terminal approval
  python3 examples/01_human_agent_loop.py --web          # Embedded Web Kanban UI approval
  python3 examples/01_human_agent_loop.py --auto-approve # Non-interactive quick check
"""

from __future__ import annotations

import argparse
from enum import Enum
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from agent_ticket import TERMINAL_STATUSES, Ticket, TicketContext, TicketHub, TicketStatus


APPROVER = "alice"
COORDINATOR = "triage"
CODER = "coder"
REVIEWER = "reviewer"


class Stage(str, Enum):
    PATCH = "patch"
    REVIEW = "review"


def ticket_stage(ticket: Ticket) -> str | None:
    if "stage" in ticket.context:
        return ticket.context["stage"]
    # Earlier demo databases recorded patch targets and review links without a stage.
    if "patch_ticket_id" in ticket.context:
        return Stage.REVIEW
    if "to_qps" in ticket.context:
        return Stage.PATCH
    return None


def build_demo_hub(db_path: str) -> TicketHub:
    hub = TicketHub(db_path=db_path)
    hub.register_human(APPROVER, "Alice (Tech Lead)", skills=["approval", "ops"])

    @hub.agent(COORDINATOR, "Triage Agent", skills=["planning", "routing"])
    def triage_agent(ctx: TicketContext) -> None:
        children = ctx.children

        failed = [c for c in children if c.status == TicketStatus.FAILED]
        if failed:
            ctx.fail(f"Sub-ticket {failed[0].id} failed: {failed[0].result_summary}")
            return

        patch_ticket = next((c for c in children if ticket_stage(c) == Stage.PATCH), None)
        if patch_ticket is None:
            ctx.comment("Assigning the gateway patch to the coder.")
            ctx.spawn(
                title="Prepare rate-limit patch",
                goal="Prepare a patch to raise the production gateway limit from 100 to 500 QPS.",
                assignee=CODER,
                key="prepare-patch",
                context={"stage": Stage.PATCH.value, "service": "api-gateway", "from_qps": 100, "to_qps": 500},
            )
            return

        if patch_ticket.status != TicketStatus.DONE:
            return

        review_ticket = next(
            (c for c in children if ticket_stage(c) == Stage.REVIEW
             and c.context.get("patch_ticket_id") == patch_ticket.id), None
        )
        if review_ticket is None:
            ctx.comment(f"Patch {patch_ticket.id} is ready for review.")
            ctx.spawn(
                title="Review rate-limit patch",
                goal="Check the proposed limit and record the review.",
                assignee=REVIEWER,
                key=f"review-{patch_ticket.id}",
                context={"stage": Stage.REVIEW.value, "patch_ticket_id": patch_ticket.id},
            )
            return

        if review_ticket.status == TicketStatus.DONE:
            ctx.add_artifact(
                "release_summary.md",
                (
                    "# Release summary\n\n"
                    f"- Patch: `{patch_ticket.id}` ({patch_ticket.result_summary})\n"
                    f"- Review: `{review_ticket.id}` ({review_ticket.result_summary})\n"
                ),
            )
            ctx.resolve("The approved patch and its review are ready.")

    @hub.agent(CODER, "Coder Agent", skills=["config", "python"])
    def coder_agent(ctx: TicketContext) -> None:
        last_input = ctx.last_input
        if last_input is None or last_input.get("approved") is None:
            ctx.comment("The production limit change requires approval.")
            ctx.request_input(
                "Approve raising the production API gateway limit from 100 to 500 QPS?",
                target_id=APPROVER,
                metadata={"risk_level": "high", "target": "api-gateway"},
            )
            return

        if last_input.get("approved") is False:
            ctx.fail(f"Change rejected: {last_input.get('reply')}")
            return

        ctx.add_artifact(
            "rate_limit.patch",
            "--- a/gateway.yaml\n+++ b/gateway.yaml\n-  max_qps: 100\n+  max_qps: 500\n",
            mime_type="text/plain",
        )
        ctx.resolve(f"Patch prepared after approval: {last_input.get('reply')}")

    @hub.agent(REVIEWER, "Reviewer Agent", skills=["qa", "review"])
    def reviewer_agent(ctx: TicketContext) -> None:
        ctx.add_artifact(
            "review_report.md",
            "## Simulated review: PASS\n\n- Syntax check: passed\n- Limit within range (<= 1000 QPS): passed\n",
        )
        ctx.resolve("Patch passed the simulated review.")

    return hub


def main() -> None:
    parser = argparse.ArgumentParser(description="Run human-agent ticket collaboration demo")
    parser.add_argument("--db", default=":memory:", help="SQLite DB path (default: :memory:)")
    parser.add_argument("--web", action="store_true", help="Open Web Kanban UI for approval")
    parser.add_argument("--port", type=int, default=8765, help="Web UI port (default: 8765)")
    parser.add_argument(
        "--auto-approve",
        action="store_true",
        help="Automatically approve human prompt without waiting for input",
    )
    args = parser.parse_args()

    hub = build_demo_hub(args.db)
    server_info = None
    try:
        if args.web:
            server_info = hub.serve_ui(port=args.port, background=True)
            _, url = server_info
            print(f"[Web UI] Board available at {url}")

        root = hub.create_ticket(
            title="Update the production gateway rate limit",
            goal="Prepare and review a configuration patch for the gateway rate-limit alert.",
            created_by=APPROVER,
            assignee=COORDINATOR,
        )
        print(f"[Main] Alice assigned {root.id} to triage.")

        if args.web:
            print("[Web UI] Open the board and approve or reject the ticket under Waiting for input.")
            final = hub.wait_for_ticket(root.id, statuses=TERMINAL_STATUSES, timeout=300.0)
        else:
            hub.wait_until_idle(timeout=5.0)
            inbox = hub.list_inbox(APPROVER)
            for waiting in inbox:
                if waiting.status == TicketStatus.WAITING_INPUT:
                    print(f"\n[Inbox -> alice] {waiting.id} ({waiting.title}) needs your input.")
                    print(f"  Prompt: {waiting.pending_prompt}")
                    if args.auto_approve:
                        approved, reply = True, "LGTM, approved automatically"
                    else:
                        ans = input("  Approve? [y/N]: ").strip().lower()
                        approved = ans in ("y", "yes")
                        reply = input("  Reply (Enter for default): ").strip() or (
                            "Approved increase to 500 QPS" if approved else "Defer the change"
                        )
                    hub.provide_input(
                        waiting.id, actor_id=APPROVER, reply=reply, approved=approved,
                        expected_version=waiting.version,
                    )
            final = hub.wait_for_ticket(root.id, statuses=TERMINAL_STATUSES, timeout=5.0)

        hub.wait_until_idle(timeout=5.0)
        assert final is not None
        print(f"\n[Done] {final.id} status: {final.status.value}")
        print(f"  Summary: {final.result_summary}")
        print("\n[Ticket tree]")
        print(f"  - {final.id} [{final.status.value}] {final.title}")
        for child in hub.list_tickets(parent_id=final.id):
            print(f"    └─ {child.id} [{child.status.value}] ({child.assignee}) {child.title}")
            for art in hub.list_artifacts(child.id):
                print(f"       [Artifact] {art.name} ({art.mime_type})")
    finally:
        if server_info is not None:
            server, _ = server_info
            server.shutdown()
            server.server_close()
        hub.close()


if __name__ == "__main__":
    main()
