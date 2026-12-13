"""Core TicketHub engine, symmetric collaboration API, guardrails, and AgentContext."""

from __future__ import annotations

import hashlib
import inspect
import logging
import math
import threading
from collections.abc import Callable
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any

from .models import (
    TERMINAL_STATUSES,
    VALID_TRANSITIONS,
    Action,
    Artifact,
    Attempt,
    ConcurrencyError,
    EscalationError,
    EventType,
    Execution,
    GuardrailError,
    InvalidTransitionError,
    NotFoundError,
    Participant,
    ParticipantKind,
    RetryableError,
    Ticket,
    TicketError,
    TicketEvent,
    TicketPermissionError,
    TicketStatus,
    TicketValidationError,
    new_id,
    require_current_turn,
    utc_now_iso,
)
from .runtime import LocalRuntime
from .store import (
    AtomicCompletionStore,
    SQLiteTicketStore,
    TicketStore,
    child_completion_payload,
)

logger = logging.getLogger(__name__)

AgentHandler = Callable[["TicketContext"], Any]
Policy = Callable[[Action, str, Ticket, str | None], bool]


def _validate_limit(name: str, value: int) -> None:
    if type(value) is not int or not 0 <= value <= 2**63 - 1:
        raise TicketValidationError(f"{name} must be a non-negative signed 64-bit integer")


def _check_version(ticket: Ticket, expected: int | None) -> None:
    if expected is None:
        return
    if type(expected) is not int or expected < 1:
        raise ConcurrencyError("expected_version must be a positive integer")
    if expected != ticket.version:
        raise ConcurrencyError(f"Expected version {expected}, found {ticket.version}")


class TicketContext:
    """A handler's turn. Reads stay live, writes require the original owner and version."""

    def __init__(
        self,
        hub: TicketHub,
        ticket: Ticket,
        agent_id: str,
        execution: Execution | None = None,
    ) -> None:
        self._hub = hub
        self._ticket_id = ticket.id
        self._agent_id = agent_id
        self._execution = execution
        self._version = ticket.version
        self._closed = False
        self._effect_index = 0

    @property
    def execution(self) -> Execution | None:
        """Frozen input boundary for this durable turn, or None for local dispatch."""
        return self._execution

    @property
    def execution_id(self) -> str | None:
        return self._execution.id if self._execution else None

    @property
    def agent_id(self) -> str:
        return self._agent_id

    @property
    def ticket(self) -> Ticket:
        """Read the current ticket without advancing this turn's write version."""
        return self._hub._require_ticket(self._ticket_id)

    def _write_version(self) -> int:
        if self._closed:
            raise ConcurrencyError(f"Handler has returned for ticket '{self._ticket_id}'")
        current = self.ticket
        require_current_turn(
            self._ticket_id,
            self.agent_id,
            self._version,
            assignee=current.assignee,
            version=current.version,
            status=current.status,
        )
        return self._version

    @property
    def events(self) -> list[TicketEvent]:
        return self._hub.list_events(self._ticket_id)

    @property
    def artifacts(self) -> list[Artifact]:
        return self._hub.list_artifacts(self._ticket_id)

    @property
    def children(self) -> list[Ticket]:
        return self._hub.list_tickets(parent_id=self._ticket_id)

    @property
    def last_input(self) -> dict[str, Any] | None:
        """Return the payload of the most recent INPUT_PROVIDED event, if any."""
        event = self._hub._find_reply(self._ticket_id)
        return dict(event.payload) if event else None

    def effect_key(self, name: str) -> str:
        """Stable across attempts and turns for a named effect on this ticket."""
        if not isinstance(name, str) or not name.strip():
            raise TicketValidationError("An effect key must be a non-empty string")
        return hashlib.sha256(f"{self._ticket_id}\0{name}".encode()).hexdigest()

    def _key(self, key: str | None) -> str | None:
        if key is not None:
            if not isinstance(self._hub.store, SQLiteTicketStore):
                raise TicketError("Keyed effects require SQLite")
            return self.effect_key(key)
        if self.execution is None:
            return None
        self._effect_index += 1
        return f"{self.execution.id}:{self._effect_index}"

    def comment(self, text: str, *, key: str | None = None) -> TicketEvent:
        return self._hub.comment(
            self._ticket_id,
            actor_id=self.agent_id,
            text=text,
            _turn_version=self._write_version(),
            _effect_key=self._key(key),
            _execution=self.execution,
        )

    def spawn(
        self,
        title: str,
        goal: str,
        *,
        assignee: str | None = None,
        context: dict[str, Any] | None = None,
        ttl_seconds: int | None = None,
        wake_parent_on_done: bool = True,
        key: str | None = None,
    ) -> Ticket:
        return self._hub.spawn_subticket(
            self._ticket_id,
            title=title,
            goal=goal,
            created_by=self.agent_id,
            assignee=assignee,
            context=context,
            ttl_seconds=ttl_seconds,
            wake_parent_on_done=wake_parent_on_done,
            _turn_version=self._write_version(),
            _effect_key=self._key(key),
            _execution=self.execution,
        )

    def wait_for_children(self, *child_ids: str) -> list[Ticket] | None:
        """Return terminal snapshots, or None to yield by returning from the handler."""
        children = {c.id: c for c in self.children}
        if any(key not in children for key in child_ids):
            raise NotFoundError("Each requested child must belong to this ticket")
        selected = [children[key] for key in child_ids] if child_ids else list(children.values())
        pending = [child for child in selected if child.status not in TERMINAL_STATUSES]
        if any(not child.wake_parent_on_done for child in pending):
            raise GuardrailError("Waiting requires child completion notifications")
        return None if pending else selected

    def assign(self, assignee_id: str) -> Ticket:
        return self._hub.assign(
            self._ticket_id,
            assignee_id=assignee_id,
            actor_id=self.agent_id,
            expected_version=self._write_version(),
            _execution=self.execution,
        )

    def request_input(
        self,
        prompt: str,
        *,
        target_id: str,
        metadata: dict[str, Any] | None = None,
    ) -> Ticket:
        return self._hub.request_input(
            self._ticket_id,
            actor_id=self.agent_id,
            prompt=prompt,
            target_id=target_id,
            metadata=metadata,
            expected_version=self._write_version(),
            _execution=self.execution,
        )

    def add_artifact(
        self,
        name: str,
        content: str,
        *,
        mime_type: str = "text/markdown",
        key: str | None = None,
    ) -> Artifact:
        return self._hub.add_artifact(
            self._ticket_id,
            actor_id=self.agent_id,
            name=name,
            content=content,
            mime_type=mime_type,
            _turn_version=self._write_version(),
            _effect_key=self._key(key),
            _execution=self.execution,
        )

    def submit_review(
        self, summary: str, *, reviewer_id: str | None = None, artifact_id: str | None = None
    ) -> Ticket:
        return self._hub.submit_review(
            self._ticket_id,
            actor_id=self.agent_id,
            summary=summary,
            reviewer_id=reviewer_id,
            artifact_id=artifact_id,
            expected_version=self._write_version(),
            _execution=self.execution,
        )

    def request_changes(self, feedback: str, *, assignee_id: str | None = None) -> Ticket:
        return self._hub.request_changes(
            self._ticket_id,
            actor_id=self.agent_id,
            feedback=feedback,
            assignee_id=assignee_id,
            expected_version=self._write_version(),
            _execution=self.execution,
        )

    def resolve(self, summary: str) -> Ticket:
        return self._hub.resolve(
            self._ticket_id,
            actor_id=self.agent_id,
            summary=summary,
            expected_version=self._write_version(),
            _execution=self.execution,
        )

    def fail(self, reason: str) -> Ticket:
        return self._hub.fail(
            self._ticket_id,
            actor_id=self.agent_id,
            reason=reason,
            expected_version=self._write_version(),
            _execution=self.execution,
        )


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
        require_atomic_completion: bool = False,
        durable: bool | None = None,
        lease_seconds: float = 30,
        max_attempts: int = 3,
        retry_delay: float = 1,
        policy: Policy | None = None,
    ) -> None:
        for name, value in (("lease_seconds", lease_seconds), ("retry_delay", retry_delay)):
            if (
                type(value) not in (int, float)
                or not 0 <= value <= threading.TIMEOUT_MAX
                or not math.isfinite(value)
            ):
                raise TicketValidationError(f"Invalid {name}")
        if lease_seconds <= 0 or type(max_attempts) is not int or not 1 <= max_attempts <= 2**63 - 1:
            raise TicketValidationError("lease_seconds and max_attempts must be positive")
        self._policy = policy
        self._lease_seconds = lease_seconds
        self._max_attempts = max_attempts
        self._retry_delay = retry_delay
        self._worker_id = new_id("worker")
        self._lifecycle = threading.Condition()
        self._closing = False
        self._active_calls = 0
        self._handling = threading.local()
        _validate_limit("default_max_depth", default_max_depth)
        _validate_limit("default_max_hops", default_max_hops)
        if type(max_workers) is not int or max_workers < 1:
            raise TicketValidationError("max_workers must be a positive integer")
        if durable is not None and type(durable) is not bool:
            raise TicketValidationError("durable must be a boolean or None")
        self.store: TicketStore = (
            store if store is not None else SQLiteTicketStore(db_path, durable=durable)
        )
        self._queue = (
            self.store if isinstance(self.store, SQLiteTicketStore) and self.store.durable else None
        )
        self.durable = self._queue is not None
        if durable is not None and durable != self.durable:
            raise TypeError("Configure durable mode on the supplied SQLiteTicketStore")
        if require_atomic_completion and not isinstance(self.store, AtomicCompletionStore):
            raise TypeError("require_atomic_completion needs an AtomicCompletionStore")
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
