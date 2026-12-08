"""Core TicketHub engine, symmetric collaboration API, guardrails, and AgentContext."""

from __future__ import annotations

import inspect
import logging
import threading
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from .models import (
    Artifact,
    ConcurrencyError,
    EventType,
    GuardrailError,
    InvalidTransitionError,
    NotFoundError,
    Participant,
    ParticipantKind,
    TERMINAL_STATUSES,
    Ticket,
    TicketEvent,
    TicketPermissionError,
    TicketStatus,
    VALID_TRANSITIONS,
    utc_now_iso,
)
from .runtime import LocalRuntime
from .store import SQLiteTicketStore, TicketStore

logger = logging.getLogger(__name__)

AgentHandler = Callable[["TicketContext"], Any]


class TicketContext:
    """Ergonomic context object passed to registered agent handlers on each turn."""

    def __init__(
        self,
        hub: TicketHub,
        ticket: Ticket,
        agent_id: str,
    ) -> None:
        self._hub = hub
        self._ticket = ticket
        self.agent_id = agent_id

    @property
    def ticket(self) -> Ticket:
        """Return the latest persisted snapshot of this ticket."""
        latest = self._hub.get_ticket(self._ticket.id)
        if latest is not None:
            self._ticket = latest
        return self._ticket

    @property
    def events(self) -> list[TicketEvent]:
        return self._hub.list_events(self._ticket.id)

    @property
    def artifacts(self) -> list[Artifact]:
        return self._hub.list_artifacts(self._ticket.id)

    @property
    def children(self) -> list[Ticket]:
        return self._hub.list_tickets(parent_id=self._ticket.id)

    @property
    def last_input(self) -> dict[str, Any] | None:
        """Return the payload of the most recent INPUT_PROVIDED event, if any."""
        for event in reversed(self.events):
            if event.event_type == EventType.INPUT_PROVIDED:
                return dict(event.payload)
        return None

    def comment(self, text: str) -> TicketEvent:
        return self._hub.comment(self._ticket.id, actor_id=self.agent_id, text=text)

    def spawn(
        self,
        title: str,
        goal: str,
        *,
        assignee: str | None = None,
        context: dict[str, Any] | None = None,
        ttl_seconds: int | None = None,
        wake_parent_on_done: bool = True,
    ) -> Ticket:
        return self._hub.spawn_subticket(
            self._ticket.id,
            title=title,
            goal=goal,
            created_by=self.agent_id,
            assignee=assignee,
            context=context,
            ttl_seconds=ttl_seconds,
            wake_parent_on_done=wake_parent_on_done,
        )

    def assign(self, assignee_id: str) -> Ticket:
        self._ticket = self._hub.assign(
            self._ticket.id, assignee_id=assignee_id, actor_id=self.agent_id
        )
        return self._ticket

    def request_input(
        self,
        prompt: str,
        *,
        target_id: str,
        metadata: dict[str, Any] | None = None,
    ) -> Ticket:
        self._ticket = self._hub.request_input(
            self._ticket.id,
            actor_id=self.agent_id,
            prompt=prompt,
            target_id=target_id,
            metadata=metadata,
        )
        return self._ticket

    def add_artifact(
        self,
        name: str,
        content: str,
        *,
        mime_type: str = "text/markdown",
    ) -> Artifact:
        return self._hub.add_artifact(
            self._ticket.id,
            actor_id=self.agent_id,
            name=name,
            content=content,
            mime_type=mime_type,
        )

    def submit_review(self, summary: str, *, reviewer_id: str | None = None) -> Ticket:
        self._ticket = self._hub.submit_review(
            self._ticket.id,
            actor_id=self.agent_id,
            summary=summary,
            reviewer_id=reviewer_id,
        )
        return self._ticket

    def resolve(self, summary: str) -> Ticket:
        self._ticket = self._hub.resolve(
            self._ticket.id, actor_id=self.agent_id, summary=summary
        )
        return self._ticket

    def fail(self, reason: str) -> Ticket:
        self._ticket = self._hub.fail(
            self._ticket.id, actor_id=self.agent_id, reason=reason
        )
        return self._ticket


class TicketHub:
    """Central ticket-based collaboration hub for humans and AI agents."""

    def __init__(
        self,
        store: TicketStore | None = None,
        *,
        db_path: str = ":memory:",
        auto_dispatch: bool = True,
        default_max_depth: int = 3,
        default_max_hops: int = 5,
        default_escalation_target: str | None = None,
        max_workers: int = 4,
    ) -> None:
        self.store: TicketStore = store or SQLiteTicketStore(db_path)
        self.auto_dispatch = auto_dispatch
        self.default_max_depth = default_max_depth
        self.default_max_hops = default_max_hops
        self.default_escalation_target = default_escalation_target
        self._handlers: dict[str, AgentHandler] = {}
        self._ticket_cond = threading.Condition()
        self._runtime = LocalRuntime(self.process_ticket, max_workers=max_workers)

    # ------------------------------------------------------------------
    # Participant registration
    # ------------------------------------------------------------------
    def register_human(
        self,
        participant_id: str,
        name: str,
        *,
        skills: list[str] | None = None,
        set_as_default_escalation: bool = False,
    ) -> Participant:
        participant = Participant(
            id=participant_id,
            name=name,
            kind=ParticipantKind.HUMAN,
            skills=list(skills or []),
        )
        self.store.save_participant(participant)
        if set_as_default_escalation or self.default_escalation_target is None:
            self.default_escalation_target = participant_id
        return participant

    def register_agent(
        self,
        participant_id: str,
        name: str,
        handler: AgentHandler | None = None,
        *,
        skills: list[str] | None = None,
    ) -> Participant:
        if handler is not None:
            for fn in (handler, getattr(handler, "__call__", None)):
                if inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn):
                    raise TypeError("Agent handlers must be synchronous functions")
        participant = Participant(
            id=participant_id,
            name=name,
            kind=ParticipantKind.AGENT,
            skills=list(skills or []),
        )
        self.store.save_participant(participant)
        if handler is not None:
            self._handlers[participant_id] = handler
        return participant

    def agent(
        self,
        participant_id: str,
        name: str | None = None,
        *,
        skills: list[str] | None = None,
    ) -> Callable[[AgentHandler], AgentHandler]:
        """Decorator to register a function as a ticket-handling agent."""

        def decorator(fn: AgentHandler) -> AgentHandler:
            self.register_agent(
                participant_id,
                name or participant_id,
                handler=fn,
                skills=skills,
            )
            return fn

        return decorator

    def get_participant(self, participant_id: str) -> Participant | None:
        return self.store.get_participant(participant_id)

    def list_participants(self) -> list[Participant]:
        return self.store.list_participants()

    def _require_participant(self, participant_id: str) -> Participant:
        p = self.store.get_participant(participant_id)
        if p is None:
            raise NotFoundError(f"Participant '{participant_id}' is not registered")
        return p

    # ------------------------------------------------------------------
    # Symmetric ticket operations
    # ------------------------------------------------------------------
    def create_ticket(
        self,
        title: str,
        goal: str,
        *,
        created_by: str,
        assignee: str | None = None,
        parent_id: str | None = None,
        context: dict[str, Any] | None = None,
        max_depth: int | None = None,
        max_hops: int | None = None,
        ttl_seconds: int | None = None,
        escalation_target: str | None = None,
        wake_parent_on_done: bool = True,
    ) -> Ticket:
        self._require_participant(created_by)
        if assignee is not None:
            self._require_participant(assignee)

        depth = 0
        eff_max_depth = self.default_max_depth if max_depth is None else max_depth
        eff_max_hops = self.default_max_hops if max_hops is None else max_hops
        eff_escalation = escalation_target or self.default_escalation_target

        if parent_id is not None:
            parent = self._require_ticket(parent_id)
            depth = parent.depth + 1
            eff_max_depth = parent.max_depth if max_depth is None else max_depth
            eff_max_hops = parent.max_hops if max_hops is None else max_hops
            if depth > eff_max_depth:
                raise GuardrailError(
                    f"Sub-ticket depth {depth} exceeds max_depth={eff_max_depth} "
                    f"for parent '{parent_id}'"
                )
            eff_escalation = (
                escalation_target
                or parent.escalation_target
                or self.default_escalation_target
            )

        now = datetime.now(timezone.utc)
        expires_at = (
            (now + timedelta(seconds=ttl_seconds)).isoformat()
            if ttl_seconds is not None
            else None
        )
        ticket_id = f"tkt_{uuid.uuid4().hex[:8]}"
        ticket = Ticket(
            id=ticket_id,
            parent_id=parent_id,
            title=title,
            goal=goal,
            context=dict(context or {}),
            created_by=created_by,
            assignee=assignee,
            status=TicketStatus.OPEN,
            depth=depth,
            hops=0,
            max_depth=eff_max_depth,
            max_hops=eff_max_hops,
            ttl_seconds=ttl_seconds,
            expires_at=expires_at,
            escalation_target=eff_escalation,
            wake_parent_on_done=wake_parent_on_done,
            created_at=now.isoformat(),
            updated_at=now.isoformat(),
        )
        event = TicketEvent(
            id=f"evt_{uuid.uuid4().hex[:12]}",
            ticket_id=ticket_id,
            seq=1,
            actor_id=created_by,
            event_type=EventType.CREATED,
            payload={
                "title": title,
                "assignee": assignee,
                "parent_id": parent_id,
                "depth": depth,
            },
            created_at=now.isoformat(),
        )
        created = self.store.create_ticket(ticket, event)
        self._notify_ticket_update()
        if assignee is not None:
            self._maybe_dispatch(created.id)
        return created

    def spawn_subticket(
        self,
        parent_id: str,
        *,
        title: str,
        goal: str,
        created_by: str,
        assignee: str | None = None,
        context: dict[str, Any] | None = None,
        ttl_seconds: int | None = None,
        wake_parent_on_done: bool = True,
    ) -> Ticket:
        return self.create_ticket(
            title=title,
            goal=goal,
            created_by=created_by,
            assignee=assignee,
            parent_id=parent_id,
            context=context,
            ttl_seconds=ttl_seconds,
            wake_parent_on_done=wake_parent_on_done,
        )

    def get_ticket(self, ticket_id: str) -> Ticket | None:
        return self.store.get_ticket(ticket_id)

    def _require_ticket(self, ticket_id: str) -> Ticket:
        ticket = self.store.get_ticket(ticket_id)
        if ticket is None:
            raise NotFoundError(f"Ticket '{ticket_id}' not found")
        return ticket

    def list_tickets(
        self,
        *,
        status: TicketStatus | None = None,
        assignee: str | None = None,
        waiting_for: str | None = None,
        parent_id: str | None = None,
    ) -> list[Ticket]:
        return self.store.list_tickets(
            status=status,
            assignee=assignee,
            waiting_for=waiting_for,
            parent_id=parent_id,
        )

    def list_inbox(self, participant_id: str) -> list[Ticket]:
        return self.store.list_inbox(participant_id)

    def list_events(self, ticket_id: str) -> list[TicketEvent]:
        return self.store.list_events(ticket_id)

    def list_artifacts(self, ticket_id: str) -> list[Artifact]:
        return self.store.list_artifacts(ticket_id)

    def _transition(
        self,
        ticket: Ticket,
        new_status: TicketStatus,
        *,
        actor_id: str,
        event_type: EventType,
        payload: dict[str, Any] | None = None,
        expected_version: int | None = None,
        **updates: Any,
    ) -> Ticket:
        if expected_version is not None and expected_version != ticket.version:
            raise ConcurrencyError(f"Expected version {expected_version}, found {ticket.version}")
        if new_status != ticket.status:
            allowed = VALID_TRANSITIONS[ticket.status]
            if new_status not in allowed:
                raise InvalidTransitionError(
                    f"Cannot transition ticket '{ticket.id}' from "
                    f"'{ticket.status.value}' to '{new_status.value}'"
                )
        updated = replace(ticket, status=new_status, **updates)
        event = TicketEvent(
            id=f"evt_{uuid.uuid4().hex[:12]}",
            ticket_id=ticket.id,
            seq=0,
            actor_id=actor_id,
            event_type=event_type,
            payload=dict(payload or {}),
            created_at=utc_now_iso(),
        )
        saved = self.store.update_ticket(
            updated,
            expected_version=ticket.version,
            event=event,
        )
        self._notify_ticket_update()
        return saved

    def claim(self, ticket_id: str, *, actor_id: str, expected_version: int | None = None) -> Ticket:
        self._require_participant(actor_id)
        ticket = self._require_ticket(ticket_id)
        if ticket.status != TicketStatus.OPEN:
            raise InvalidTransitionError(
                f"Only OPEN tickets can be claimed; current status is '{ticket.status.value}'"
            )
        return self._transition(
            ticket,
            TicketStatus.IN_PROGRESS,
            actor_id=actor_id,
            event_type=EventType.STATUS_CHANGED,
            payload={"from": ticket.status.value, "to": TicketStatus.IN_PROGRESS.value},
            expected_version=expected_version,
            assignee=actor_id,
        )

    def assign(
        self,
        ticket_id: str,
        *,
        assignee_id: str,
        actor_id: str,
        expected_version: int | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        self._require_participant(assignee_id)
        ticket = self._require_ticket(ticket_id)
        if ticket.status in TERMINAL_STATUSES:
            raise InvalidTransitionError(
                f"Cannot reassign terminal ticket '{ticket_id}' ({ticket.status.value})"
            )

        next_hops = ticket.hops + 1
        if next_hops > ticket.max_hops:
            return self.escalate(
                ticket_id,
                actor_id=actor_id,
                reason=f"Max handoff hops ({ticket.max_hops}) exceeded when assigning to '{assignee_id}'",
                expected_version=expected_version,
            )

        next_status = (
            TicketStatus.IN_PROGRESS
            if ticket.status == TicketStatus.OPEN
            else ticket.status
        )
        saved = self._transition(
            ticket,
            next_status,
            actor_id=actor_id,
            event_type=EventType.ASSIGNED,
            payload={
                "from_assignee": ticket.assignee,
                "to_assignee": assignee_id,
                "hops": next_hops,
            },
            expected_version=expected_version,
            assignee=assignee_id,
            hops=next_hops,
        )
        if saved.status != TicketStatus.WAITING_INPUT:
            self._maybe_dispatch(saved.id)
        return saved

    def escalate(
        self,
        ticket_id: str,
        *,
        actor_id: str,
        reason: str,
        target_id: str | None = None,
        expected_version: int | None = None,
    ) -> Ticket:
        ticket = self._require_ticket(ticket_id)
        if ticket.status in TERMINAL_STATUSES:
            raise InvalidTransitionError(
                f"Cannot escalate terminal ticket '{ticket_id}' ({ticket.status.value})"
            )
        target = target_id or ticket.escalation_target or self.default_escalation_target
        if target is None:
            raise GuardrailError(
                f"Guardrail triggered for '{ticket_id}' ({reason}), "
                "and no escalation_target human is configured"
            )
        self._require_participant(target)
        return self._transition(
            ticket,
            TicketStatus.WAITING_INPUT,
            actor_id=actor_id,
            event_type=EventType.ESCALATED,
            payload={"reason": reason, "escalated_to": target},
            expected_version=expected_version,
            waiting_for=target,
            pending_prompt=f"[ESCALATED] {reason}",
        )

    def comment(self, ticket_id: str, *, actor_id: str, text: str) -> TicketEvent:
        self._require_participant(actor_id)
        return self.store.append_event(
            ticket_id,
            actor_id=actor_id,
            event_type=EventType.COMMENT,
            payload={"text": text},
        )

    def request_input(
        self,
        ticket_id: str,
        *,
        actor_id: str,
        prompt: str,
        target_id: str,
        metadata: dict[str, Any] | None = None,
        expected_version: int | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        self._require_participant(target_id)
        ticket = self._require_ticket(ticket_id)
        return self._transition(
            ticket,
            TicketStatus.WAITING_INPUT,
            actor_id=actor_id,
            event_type=EventType.INPUT_REQUESTED,
            payload={
                "prompt": prompt,
                "target_id": target_id,
                "metadata": dict(metadata or {}),
            },
            expected_version=expected_version,
            waiting_for=target_id,
            pending_prompt=prompt,
        )

    def provide_input(
        self,
        ticket_id: str,
        *,
        actor_id: str,
        reply: str,
        approved: bool | None = None,
        expected_version: int,
    ) -> Ticket:
        self._require_participant(actor_id)
        ticket = self._require_ticket(ticket_id)
        payload: dict[str, Any] = {"reply": reply, "request_version": expected_version}
        if approved is not None:
            payload["approved"] = approved

        def replay_or_conflict() -> Ticket:
            for event in reversed(self.list_events(ticket_id)):
                if (event.event_type == EventType.INPUT_PROVIDED
                        and event.payload.get("request_version") == expected_version):
                    if event.actor_id == actor_id and event.payload == payload:
                        return self._require_ticket(ticket_id)
                    break
            raise ConcurrencyError(f"Reply conflicts with ticket '{ticket_id}' version {expected_version}")

        if type(expected_version) is not int or expected_version < 1:
            raise ConcurrencyError("expected_version must be a positive integer")
        if ticket.version != expected_version:
            return replay_or_conflict()
        if ticket.status != TicketStatus.WAITING_INPUT:
            raise InvalidTransitionError(
                f"Ticket '{ticket_id}' is not waiting for input (status={ticket.status.value})"
            )
        if ticket.waiting_for is not None and ticket.waiting_for != actor_id:
            raise TicketPermissionError(
                f"Ticket '{ticket_id}' is waiting for '{ticket.waiting_for}', not '{actor_id}'"
            )

        try:
            saved = self._transition(
                ticket,
                TicketStatus.IN_PROGRESS,
                actor_id=actor_id,
                event_type=EventType.INPUT_PROVIDED,
                payload=payload,
                expected_version=expected_version,
                waiting_for=None,
                pending_prompt=None,
            )
        except ConcurrencyError:
            return replay_or_conflict()
        self._maybe_dispatch(saved.id)
        return saved

    def add_artifact(
        self,
        ticket_id: str,
        *,
        actor_id: str,
        name: str,
        content: str,
        mime_type: str = "text/markdown",
    ) -> Artifact:
        self._require_participant(actor_id)
        artifact = Artifact(
            id=f"art_{uuid.uuid4().hex[:10]}",
            ticket_id=ticket_id,
            name=name,
            mime_type=mime_type,
            content=content,
            created_by=actor_id,
        )
        event = TicketEvent(
            id=f"evt_{uuid.uuid4().hex[:12]}",
            ticket_id=ticket_id,
            seq=0,
            actor_id=actor_id,
            event_type=EventType.ARTIFACT_ADDED,
            payload={"artifact_id": artifact.id, "name": name, "mime_type": mime_type},
        )
        saved = self.store.add_artifact(artifact, event)
        self._notify_ticket_update()
        return saved

    def submit_review(
        self,
        ticket_id: str,
        *,
        actor_id: str,
        summary: str,
        reviewer_id: str | None = None,
        expected_version: int | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        if reviewer_id is not None:
            self._require_participant(reviewer_id)
        ticket = self._require_ticket(ticket_id)
        next_assignee = reviewer_id or ticket.assignee
        saved = self._transition(
            ticket,
            TicketStatus.IN_REVIEW,
            actor_id=actor_id,
            event_type=EventType.STATUS_CHANGED,
            payload={
                "from": ticket.status.value,
                "to": TicketStatus.IN_REVIEW.value,
                "summary": summary,
                "reviewer_id": next_assignee,
            },
            expected_version=expected_version,
            assignee=next_assignee,
            result_summary=summary,
        )
        if reviewer_id is not None:
            self._maybe_dispatch(saved.id)
        return saved

    def request_changes(
        self,
        ticket_id: str,
        *,
        actor_id: str,
        feedback: str,
        assignee_id: str | None = None,
        expected_version: int | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        ticket = self._require_ticket(ticket_id)
        if ticket.status != TicketStatus.IN_REVIEW:
            raise InvalidTransitionError(
                f"Ticket '{ticket_id}' must be in_review to request changes"
            )
        target = assignee_id or ticket.assignee
        if target is not None:
            self._require_participant(target)
        saved = self._transition(
            ticket,
            TicketStatus.IN_PROGRESS,
            actor_id=actor_id,
            event_type=EventType.STATUS_CHANGED,
            payload={
                "from": ticket.status.value,
                "to": TicketStatus.IN_PROGRESS.value,
                "feedback": feedback,
            },
            expected_version=expected_version,
            assignee=target,
        )
        self._maybe_dispatch(saved.id)
        return saved

    def resolve(
        self,
        ticket_id: str,
        *,
        actor_id: str,
        summary: str,
        expected_version: int | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        ticket = self._require_ticket(ticket_id)
        saved = self._transition(
            ticket,
            TicketStatus.DONE,
            actor_id=actor_id,
            event_type=EventType.STATUS_CHANGED,
            payload={
                "from": ticket.status.value,
                "to": TicketStatus.DONE.value,
                "summary": summary,
            },
            expected_version=expected_version,
            waiting_for=None,
            pending_prompt=None,
            result_summary=summary,
        )
        self._wake_parent_if_needed(saved)
        return saved

    def fail(
        self,
        ticket_id: str,
        *,
        actor_id: str,
        reason: str,
        expected_version: int | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        ticket = self._require_ticket(ticket_id)
        saved = self._transition(
            ticket,
            TicketStatus.FAILED,
            actor_id=actor_id,
            event_type=EventType.STATUS_CHANGED,
            payload={
                "from": ticket.status.value,
                "to": TicketStatus.FAILED.value,
                "reason": reason,
            },
            expected_version=expected_version,
            waiting_for=None,
            pending_prompt=None,
            result_summary=reason,
        )
        self._wake_parent_if_needed(saved)
        return saved

    def cancel(
        self,
        ticket_id: str,
        *,
        actor_id: str,
        reason: str = "Cancelled",
        expected_version: int | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        ticket = self._require_ticket(ticket_id)
        saved = self._transition(
            ticket,
            TicketStatus.CANCELLED,
            actor_id=actor_id,
            event_type=EventType.STATUS_CHANGED,
            payload={
                "from": ticket.status.value,
                "to": TicketStatus.CANCELLED.value,
                "reason": reason,
            },
            expected_version=expected_version,
            waiting_for=None,
            pending_prompt=None,
            result_summary=reason,
        )
        self._wake_parent_if_needed(saved)
        return saved

    def check_expired_tickets(self, *, actor_id: str = "system") -> list[Ticket]:
        """Escalate tickets whose SLA ttl_seconds has elapsed."""
        now_iso = utc_now_iso()
        escalated: list[Ticket] = []
        for ticket in self.store.list_expired_tickets(now_iso):
            try:
                updated = self.escalate(
                    ticket.id,
                    actor_id=actor_id,
                    reason=f"Ticket TTL ({ticket.ttl_seconds}s) expired",
                    expected_version=ticket.version,
                )
                escalated.append(updated)
            except (ConcurrencyError, InvalidTransitionError, GuardrailError):
                continue
        return escalated

    # ------------------------------------------------------------------
    # Dispatch & lifecycle coordination
    # ------------------------------------------------------------------
    def _maybe_dispatch(self, ticket_id: str) -> None:
        if not self.auto_dispatch:
            return
        ticket = self.store.get_ticket(ticket_id)
        if ticket is None or ticket.assignee is None:
            return
        if ticket.assignee in self._handlers:
            self._runtime.schedule(ticket_id)

    def _wake_parent_if_needed(self, child: Ticket) -> None:
        if not child.wake_parent_on_done or child.parent_id is None:
            return
        parent = self.store.get_ticket(child.parent_id)
        if parent is None or parent.status in TERMINAL_STATUSES:
            return
        self.store.append_event(
            parent.id,
            actor_id=child.assignee or child.created_by,
            event_type=EventType.CHILD_COMPLETED,
            payload={
                "child_id": child.id,
                "child_title": child.title,
                "child_status": child.status.value,
                "result_summary": child.result_summary,
            },
        )
        self._notify_ticket_update()
        if parent.status != TicketStatus.WAITING_INPUT:
            self._maybe_dispatch(parent.id)

    def process_ticket(self, ticket_id: str) -> None:
        """Execute one turn for the ticket's currently assigned agent handler."""
        ticket = self.store.get_ticket(ticket_id)
        if ticket is None or ticket.assignee is None:
            return
        if ticket.status in TERMINAL_STATUSES or ticket.status == TicketStatus.WAITING_INPUT:
            return
        handler = self._handlers.get(ticket.assignee)
        if handler is None:
            return

        if ticket.status == TicketStatus.OPEN:
            try:
                ticket = self.claim(
                    ticket.id,
                    actor_id=ticket.assignee,
                    expected_version=ticket.version,
                )
            except (ConcurrencyError, InvalidTransitionError):
                return

        ctx = TicketContext(self, ticket, agent_id=ticket.assignee)
        try:
            result = handler(ctx)
            if inspect.isawaitable(result) or inspect.isasyncgen(result):
                if inspect.iscoroutine(result):
                    result.close()
                raise TypeError("Agent handlers must complete synchronously")
        except Exception as exc:
            logger.exception("Agent '%s' failed on ticket '%s'", ticket.assignee, ticket.id)
            latest = self.store.get_ticket(ticket.id)
            if latest is not None and latest.status not in TERMINAL_STATUSES:
                try:
                    self.fail(
                        latest.id,
                        actor_id=ticket.assignee,
                        reason=f"Agent exception: {exc}",
                        expected_version=latest.version,
                    )
                except (ConcurrencyError, InvalidTransitionError):
                    pass

    def _notify_ticket_update(self) -> None:
        with self._ticket_cond:
            self._ticket_cond.notify_all()

    def wait_until_idle(self, timeout: float | None = 10.0) -> bool:
        return self._runtime.wait_until_idle(timeout=timeout)

    def wait_for_ticket(
        self,
        ticket_id: str,
        *,
        statuses: set[TicketStatus] | frozenset[TicketStatus],
        timeout: float = 10.0,
    ) -> Ticket | None:
        """Wait until a ticket reaches one of the target statuses or timeout expires."""
        deadline = datetime.now(timezone.utc).timestamp() + timeout
        with self._ticket_cond:
            while True:
                ticket = self.store.get_ticket(ticket_id)
                if ticket is not None and ticket.status in statuses:
                    return ticket
                remaining = deadline - datetime.now(timezone.utc).timestamp()
                if remaining <= 0:
                    return ticket
                self._ticket_cond.wait(timeout=min(remaining, 0.25))

    def serve_ui(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 8765,
        background: bool = False,
    ) -> Any:
        """Launch the built-in zero-dependency web Kanban & approval console."""
        from .web_ui import serve_ui

        return serve_ui(self, host=host, port=port, background=background)

    def close(self) -> None:
        self._runtime.close(wait=True)
        self.store.close()
