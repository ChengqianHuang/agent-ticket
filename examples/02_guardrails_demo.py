"""Demonstrate built-in guardrails: max_depth, max_hops escalation, TTL SLA, and optimistic locking."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from agent_ticket import ConcurrencyError, GuardrailError, TicketHub


def main() -> None:
    hub = TicketHub(auto_dispatch=False, default_max_depth=2, default_max_hops=2)
    hub.register_human("alice", "Alice", set_as_default_escalation=True)
    hub.register_agent("agent_a", "Agent A")
    hub.register_agent("agent_b", "Agent B")

    try:
        # 1. Sub-ticket max_depth guardrail
        t0 = hub.create_ticket("Root", "Depth 0", created_by="alice", assignee="agent_a")
        t1 = hub.spawn_subticket(t0.id, title="Child 1", goal="Depth 1", created_by="agent_a")
        t2 = hub.spawn_subticket(t1.id, title="Child 2", goal="Depth 2", created_by="agent_a")
        try:
            hub.spawn_subticket(t2.id, title="Child 3", goal="Depth 3", created_by="agent_a")
        except GuardrailError as exc:
            print(f"[1. Depth Guardrail] Blocked -> {exc}")

        # 2. Max handoff hops -> automatic escalation to human
        pingpong = hub.create_ticket("PingPong", "Avoid loop", created_by="alice", assignee="agent_a")
        hub.assign(pingpong.id, assignee_id="agent_b", actor_id="agent_a")  # hop 1
        hub.assign(pingpong.id, assignee_id="agent_a", actor_id="agent_b")  # hop 2
        escalated = hub.assign(pingpong.id, assignee_id="agent_b", actor_id="agent_a")  # hop 3 > 2
        print(
            f"[2. Hops Guardrail] status={escalated.status.value}, "
            f"waiting_for={escalated.waiting_for}, prompt={escalated.pending_prompt}"
        )

        # 3. SLA TTL expiration -> automatic escalation
        sla_ticket = hub.create_ticket(
            "Urgent SLA", "Must finish quickly", created_by="alice", assignee="agent_a", ttl_seconds=0
        )
        expired = hub.check_expired_tickets()
        print(
            f"[3. TTL Escalation] escalated={len(expired)}, "
            f"ticket={sla_ticket.id} -> status={expired[0].status.value}"
        )

        # 4. Optimistic locking concurrency check
        fresh = hub.create_ticket("Concurrent", "Test version", created_by="alice", assignee="agent_a")
        stale_version = fresh.version
        hub.assign(fresh.id, assignee_id="agent_b", actor_id="alice", expected_version=stale_version)
        try:
            hub.assign(
                fresh.id, assignee_id="agent_a", actor_id="agent_b", expected_version=stale_version
            )
        except ConcurrencyError as exc:
            print(f"[4. Optimistic Lock] Version conflict -> {exc}")
    finally:
        hub.close()


if __name__ == "__main__":
    main()
