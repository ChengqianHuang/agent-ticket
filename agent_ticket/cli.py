"""CLI tool for inspecting tickets, viewing inboxes, replying to approvals, and launching the Web UI."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence

from .hub import Policy, TicketHub
from .models import TicketError, TicketStatus


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agent-ticket",
        description="CLI for inspecting and acting on agent-ticket SQLite workflows",
    )
    parser.add_argument(
        "--db",
        default="tickets.db",
        help="Path to SQLite database file (default: tickets.db)",
    )
    parser.add_argument(
        "--durable",
        action="store_true",
        default=None,
        help="Enable persistent scheduling for this database (later opens inherit the setting)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("participants", help="List registered humans and agents")

    p_list = sub.add_parser("list", help="List tickets")
    p_list.add_argument(
        "--status",
        choices=[s.value for s in TicketStatus],
        default=None,
        help="Filter by ticket status",
    )

    p_inbox = sub.add_parser("inbox", help="List active or waiting tickets for a participant")
    p_inbox.add_argument("participant_id")

    p_show = sub.add_parser("show", help="Show ticket details, events, and artifacts")
    p_show.add_argument("ticket_id")

    p_create = sub.add_parser("create", help="Create a new ticket")
    p_create.add_argument("--by", required=True, help="Creator participant ID")
    p_create.add_argument("--to", default=None, help="Assignee participant ID")
    p_create.add_argument("--title", required=True)
    p_create.add_argument("--goal", required=True)

    p_reply = sub.add_parser("reply", help="Provide input / approve / reject a waiting ticket")
    p_reply.add_argument("ticket_id")
    p_reply.add_argument("--by", required=True, help="Participant ID answering the prompt")
    p_reply.add_argument("--reply", required=True, help="Reply text")
    p_reply.add_argument(
        "--expected-version", type=int, required=True, help="Version shown with the prompt in inbox"
    )
    decision = p_reply.add_mutually_exclusive_group()
    decision.add_argument("--approve", action="store_true", help="Mark approved=True")
    decision.add_argument("--reject", action="store_true", help="Mark approved=False")

    p_comment = sub.add_parser("comment", help="Add a comment to a ticket")
    p_comment.add_argument("ticket_id")
    p_comment.add_argument("--by", required=True)
    p_comment.add_argument("--text", required=True)

    p_ui = sub.add_parser("ui", help="Start the embedded Web Kanban console")
    p_ui.add_argument("--host", default="127.0.0.1")
    p_ui.add_argument("--port", type=int, default=8765)

    return parser


def main(argv: Sequence[str] | None = None, *, policy: Policy | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        hub = TicketHub(db_path=args.db, auto_dispatch=False, durable=args.durable, policy=policy)
    except TicketError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    try:
        if args.command == "participants":
            for p in hub.list_participants():
                skills = ", ".join(p.skills) if p.skills else "-"
                print(f"{p.id:<16} [{p.kind.value:<5}] {p.name} (skills: {skills})")
            return 0

        if args.command == "list":
            status = TicketStatus(args.status) if args.status else None
            tickets = hub.list_tickets(status=status)
            for t in tickets:
                target = t.waiting_for or t.assignee or "-"
                print(f"{t.id} [{t.status.value:<13}] -> {target:<12} | {t.title}")
            if not tickets:
                print("(no tickets)")
            return 0

        if args.command == "inbox":
            tickets = hub.list_inbox(args.participant_id)
            for t in tickets:
                prompt = f" | prompt: {t.pending_prompt}" if t.pending_prompt else ""
                print(f"{t.id} [{t.status.value:<13}] {t.title} v{t.version}{prompt}")
            if not tickets:
                print("(inbox empty)")
            return 0

        if args.command == "show":
            ticket = hub.get_ticket(args.ticket_id)
            if ticket is None:
                print(f"Ticket '{args.ticket_id}' not found", file=sys.stderr)
                return 1
            print(json.dumps(ticket.to_dict(), ensure_ascii=False, indent=2))
            print("\n--- Events ---")
            for evt in hub.list_events(ticket.id):
                print(f"#{evt.seq} [{evt.event_type.value}] by {evt.actor_id}: {evt.payload}")
            artifacts = hub.list_artifacts(ticket.id)
            if artifacts:
                print("\n--- Artifacts ---")
                for art in artifacts:
                    print(f"- {art.name} ({art.mime_type}) by {art.created_by}:\n{art.content}\n")
            return 0

        if args.command == "create":
            ticket = hub.create_ticket(
                title=args.title,
                goal=args.goal,
                created_by=args.by,
                assignee=args.to,
            )
            print(f"Created {ticket.id} [{ticket.status.value}]")
            return 0

        if args.command == "reply":
            approved = True if args.approve else (False if args.reject else None)
            updated = hub.provide_input(
                args.ticket_id,
                actor_id=args.by,
                reply=args.reply,
                approved=approved,
                expected_version=args.expected_version,
            )
            print(f"Updated {updated.id} -> {updated.status.value}")
            return 0

        if args.command == "comment":
            evt = hub.comment(args.ticket_id, actor_id=args.by, text=args.text)
            print(f"Added comment #{evt.seq} on {evt.ticket_id}")
            return 0

        if args.command == "ui":
            hub.serve_ui(host=args.host, port=args.port, background=False)
            return 0

        return 1
    except TicketError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    finally:
        hub.close()
