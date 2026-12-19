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
        self,
        summary: str,
        *,
        reviewer_id: str | None = None,
        artifact_id: str | None = None,
        approver_id: str | None = None,
    ) -> Ticket:
        return self._hub.submit_review(
            self._ticket_id,
            actor_id=self.agent_id,
            summary=summary,
            reviewer_id=reviewer_id,
            artifact_id=artifact_id,
            approver_id=approver_id,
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
            if not callable(handler):
                raise TypeError("Agent handlers must be callable")
            for fn in (handler, handler.__call__):
                if (
                    inspect.iscoroutinefunction(fn)
                    or inspect.isasyncgenfunction(fn)
                    or inspect.isgeneratorfunction(fn)
                ):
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
    def _turn_options(self, version: int | None, key: str | None) -> dict[str, Any]:
        # Older stores support versioned transitions only. Keep their call signatures intact.
        if version is None or not getattr(self.store, "supports_turn_checks", False):
            return {}
        options: dict[str, Any] = {"turn_version": version}
        if key is not None:
            options["effect_key"] = key
        return options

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
        _effect_key: str | None = None,
        _turn_version: int | None = None,
        _execution: Execution | None = None,
    ) -> Ticket:
        self._require_participant(created_by)
        if assignee is not None:
            self._require_participant(assignee)

        if type(wake_parent_on_done) is not bool:
            raise TicketValidationError("wake_parent_on_done must be a boolean")
        if ttl_seconds is not None:
            _validate_limit("ttl_seconds", ttl_seconds)

        parent = self._require_ticket(parent_id) if parent_id is not None else None
        depth = parent.depth + 1 if parent else 0
        depth_limit = parent.max_depth if parent else self.default_max_depth
        hop_limit = parent.max_hops if parent else self.default_max_hops
        eff_max_depth = depth_limit if max_depth is None else max_depth
        eff_max_hops = hop_limit if max_hops is None else max_hops
        _validate_limit("max_depth", eff_max_depth)
        _validate_limit("max_hops", eff_max_hops)
        if parent is not None:
            if eff_max_depth > depth_limit:
                raise GuardrailError(f"Child max_depth cannot exceed parent limit {depth_limit}")
            if eff_max_hops > hop_limit:
                raise GuardrailError(f"Child max_hops cannot exceed parent limit {hop_limit}")
            if depth > eff_max_depth:
                raise GuardrailError(
                    f"Sub-ticket depth {depth} exceeds max_depth={eff_max_depth} for parent '{parent_id}'"
                )
        eff_escalation = (
            escalation_target
            or (parent.escalation_target if parent else None)
            or self.default_escalation_target
        )

        now = datetime.now(timezone.utc)
        expires_at = None
        if ttl_seconds is not None:
            try:
                expires_at = (now + timedelta(seconds=ttl_seconds)).isoformat()
            except OverflowError as exc:
                raise TicketValidationError("ttl_seconds exceeds the supported date range") from exc
        ticket_id = new_id("tkt")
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
            id=new_id("evt"),
            execution_id=_execution.id if _execution else None,
            generation=_execution.generation if _execution else None,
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
        created = self.store.create_ticket(ticket, event, **self._turn_options(_turn_version, _effect_key))
        if created.id != ticket.id:
            return created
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
        _effect_key: str | None = None,
        _turn_version: int | None = None,
        _execution: Execution | None = None,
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
            _turn_version=_turn_version,
            _effect_key=_effect_key,
            _execution=_execution,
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

    def list_events(
        self, ticket_id: str, *, after_seq: int = 0, limit: int | None = None
    ) -> list[TicketEvent]:
        _validate_limit("after_seq", after_seq)
        if limit is not None:
            _validate_limit("limit", limit)
        if isinstance(self.store, SQLiteTicketStore):
            return self.store.list_events(ticket_id, after_seq=after_seq, limit=limit)
        return [e for e in self.store.list_events(ticket_id) if e.seq > after_seq][:limit]

    def _find_reply(self, ticket_id: str, version: int | None = None) -> TicketEvent | None:
        if isinstance(self.store, SQLiteTicketStore):
            return self.store.find_reply(ticket_id, version)
        for event in reversed(self.list_events(ticket_id)):
            if event.event_type == EventType.INPUT_PROVIDED and (
                version is None or event.payload.get("request_version") == version
            ):
                return event
        return None

    def list_artifacts(self, ticket_id: str) -> list[Artifact]:
        return self.store.list_artifacts(ticket_id)

    def _authorize(self, action: Action, actor: str, ticket: Ticket, target: str | None = None) -> None:
        if self._policy is not None and self._policy(action, actor, deepcopy(ticket), target) is not True:
            raise TicketPermissionError(f"Actor '{actor}' cannot {action.value} ticket '{ticket.id}'")

    def _transition(
        self,
        ticket: Ticket,
        new_status: TicketStatus,
        *,
        actor_id: str,
        event_type: EventType,
        payload: dict[str, Any] | None = None,
        expected_version: int | None = None,
        _execution: Execution | None = None,
        **updates: Any,
    ) -> Ticket:
        _check_version(ticket, expected_version)
        reassignment = (
            event_type == EventType.ASSIGNED
            and new_status == ticket.status
            and ticket.status
            in (TicketStatus.IN_PROGRESS, TicketStatus.WAITING_INPUT, TicketStatus.IN_REVIEW)
        )
        if not reassignment and new_status not in VALID_TRANSITIONS[ticket.status]:
            raise InvalidTransitionError(
                f"Cannot transition ticket '{ticket.id}' from "
                f"'{ticket.status.value}' to '{new_status.value}'"
            )
        updated = replace(ticket, status=new_status, **updates)
        event = TicketEvent(
            id=new_id("evt"),
            execution_id=_execution.id if _execution else None,
            generation=_execution.generation if _execution else None,
            ticket_id=ticket.id,
            seq=0,
            actor_id=actor_id,
            event_type=event_type,
            payload=dict(payload or {}),
            created_at=utc_now_iso(),
        )
        if new_status in TERMINAL_STATUSES and isinstance(self.store, AtomicCompletionStore):
            result = self.store.complete_ticket(updated, expected_version=ticket.version, event=event)
            self._notify_ticket_update()
            if result.parent_to_dispatch is not None:
                self._maybe_dispatch(result.parent_to_dispatch)
            return result.ticket

        saved = self.store.update_ticket(updated, expected_version=ticket.version, event=event)
        self._notify_ticket_update()
        if new_status in TERMINAL_STATUSES:
            self._notify_parent_legacy(saved)
        return saved

    def claim(self, ticket_id: str, *, actor_id: str, expected_version: int | None = None) -> Ticket:
        self._require_participant(actor_id)
        ticket = self._require_ticket(ticket_id)
        self._authorize(Action.CLAIM, actor_id, ticket, actor_id)
        if ticket.status != TicketStatus.OPEN:
            raise InvalidTransitionError(
                f"Only OPEN tickets can be claimed; current status is '{ticket.status.value}'"
            )
        saved = self._transition(
            ticket,
            TicketStatus.IN_PROGRESS,
            actor_id=actor_id,
            event_type=EventType.STATUS_CHANGED,
            payload={"from": ticket.status.value, "to": TicketStatus.IN_PROGRESS.value},
            expected_version=expected_version,
            assignee=actor_id,
        )
        if self.durable:
            self._maybe_dispatch(ticket_id)
        return saved

    def assign(
        self,
        ticket_id: str,
        *,
        assignee_id: str,
        actor_id: str,
        expected_version: int | None = None,
        _execution: Execution | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        self._require_participant(assignee_id)
        ticket = self._require_ticket(ticket_id)
        self._authorize(Action.ASSIGN, actor_id, ticket, assignee_id)
        if ticket.status in TERMINAL_STATUSES:
            raise InvalidTransitionError(
                f"Cannot reassign terminal ticket '{ticket_id}' ({ticket.status.value})"
            )

        next_hops = ticket.hops + 1
        if next_hops > ticket.max_hops:
            _check_version(ticket, expected_version)
            if ticket.status == TicketStatus.WAITING_INPUT:
                raise GuardrailError("Handoff limit exceeded during a pending input request")
            return self.escalate(
                ticket_id,
                actor_id=actor_id,
                reason=f"Max handoff hops ({ticket.max_hops}) exceeded when assigning to '{assignee_id}'",
                expected_version=ticket.version,
                _execution=_execution,
            )

        next_status = TicketStatus.IN_PROGRESS if ticket.status == TicketStatus.OPEN else ticket.status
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
            _execution=_execution,
            assignee=assignee_id,
            hops=next_hops,
            reviewer_id=assignee_id
            if ticket.status == TicketStatus.IN_REVIEW or ticket.review_suspended
            else ticket.reviewer_id,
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
        _execution: Execution | None = None,
    ) -> Ticket:
        ticket = self._require_ticket(ticket_id)
        _check_version(ticket, expected_version)
        if ticket.status not in (TicketStatus.OPEN, TicketStatus.IN_PROGRESS):
            raise InvalidTransitionError(
                f"Cannot escalate ticket '{ticket_id}' from '{ticket.status.value}'"
            )
        target = target_id or ticket.escalation_target or self.default_escalation_target
        self._authorize(Action.ESCALATE, actor_id, ticket, target)
        if target is None:
            raise GuardrailError(
                f"Guardrail triggered for '{ticket_id}' ({reason}), "
                "and no escalation_target human is configured"
            )
        if self._require_participant(target).kind != ParticipantKind.HUMAN:
            raise GuardrailError(f"Escalation target '{target}' must be human")
        return self._transition(
            ticket,
            TicketStatus.WAITING_INPUT,
            actor_id=actor_id,
            event_type=EventType.ESCALATED,
            payload={"reason": reason, "escalated_to": target},
            expected_version=expected_version,
            _execution=_execution,
            waiting_for=target,
            pending_prompt=f"[ESCALATED] {reason}",
        )

    def comment(
        self,
        ticket_id: str,
        *,
        actor_id: str,
        text: str,
        _effect_key: str | None = None,
        _turn_version: int | None = None,
        _execution: Execution | None = None,
    ) -> TicketEvent:
        self._require_participant(actor_id)
        options: dict[str, Any] = self._turn_options(_turn_version, _effect_key)
        if _execution is not None:
            options.update(execution_id=_execution.id, generation=_execution.generation)
        return self.store.append_event(
            ticket_id,
            actor_id=actor_id,
            event_type=EventType.COMMENT,
            payload={"text": text},
            **options,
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
        _execution: Execution | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        self._require_participant(target_id)
        ticket = self._require_ticket(ticket_id)
        self._authorize(Action.REQUEST_INPUT, actor_id, ticket, target_id)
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
            _execution=_execution,
            review_suspended=ticket.status == TicketStatus.IN_REVIEW,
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
        self._authorize(Action.PROVIDE_INPUT, actor_id, ticket, None)
        if approved is not None and type(approved) is not bool:
            raise TicketValidationError("approved must be a boolean or None")
        if not isinstance(reply, str):
            raise TicketValidationError("reply must be a string")
        payload: dict[str, Any] = {"reply": reply, "request_version": expected_version}
        if approved is not None:
            payload["approved"] = approved

        def replay_or_conflict() -> Ticket:
            event = self._find_reply(ticket_id, expected_version)
            if (
                event is not None
                and event.actor_id == actor_id
                and event.payload.get("approved") is approved
                and event.payload == payload
            ):
                return self._require_ticket(ticket_id)
            raise ConcurrencyError(f"Reply conflicts with ticket '{ticket_id}' version {expected_version}")

        if type(expected_version) is not int or not 1 <= expected_version < 2**63:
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

        # A refusal also protects older callers that never named an approver.
        # Ordinary answers cannot erase it, even after transfer to another worker.
        approver = ticket.approver_id
        decision = ticket.approval_granted
        if approver is None and approved is not None and (ticket.review_suspended or not approved):
            approver = actor_id
        if approved is not None and approver is not None:
            if actor_id != approver:
                raise TicketPermissionError(f"Only '{approver}' can decide this approval")
            decision = approved

        expires_at = ticket.expires_at
        if expires_at is not None and expires_at <= utc_now_iso():
            expires_at = None
        try:
            saved = self._transition(
                ticket,
                TicketStatus.IN_REVIEW if ticket.review_suspended else TicketStatus.IN_PROGRESS,
                review_suspended=False,
                actor_id=actor_id,
                event_type=EventType.INPUT_PROVIDED,
                payload=payload,
                approver_id=approver,
                approval_granted=decision,
                expires_at=expires_at,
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
        _effect_key: str | None = None,
        _turn_version: int | None = None,
        _execution: Execution | None = None,
    ) -> Artifact:
        self._require_participant(actor_id)
        artifact = Artifact(
            id=new_id("art"),
            execution_id=_execution.id if _execution else None,
            generation=_execution.generation if _execution else None,
            ticket_id=ticket_id,
            name=name,
            mime_type=mime_type,
            content=content,
            created_by=actor_id,
        )
        event = TicketEvent(
            id=new_id("evt"),
            execution_id=_execution.id if _execution else None,
            generation=_execution.generation if _execution else None,
            ticket_id=ticket_id,
            seq=0,
            actor_id=actor_id,
            event_type=EventType.ARTIFACT_ADDED,
            payload={"artifact_id": artifact.id, "name": name, "mime_type": mime_type},
        )
        saved = self.store.add_artifact(artifact, event, **self._turn_options(_turn_version, _effect_key))
        self._notify_ticket_update()
        return saved

    def submit_review(
        self,
        ticket_id: str,
        *,
        actor_id: str,
        summary: str,
        reviewer_id: str | None = None,
        artifact_id: str | None = None,
        approver_id: str | None = None,
        expected_version: int | None = None,
        _execution: Execution | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        if reviewer_id is not None:
            self._require_participant(reviewer_id)
        ticket = self._require_ticket(ticket_id)
        self._authorize(Action.SUBMIT_REVIEW, actor_id, ticket, reviewer_id)
        if approver_id is not None:
            self._require_participant(approver_id)
            if ticket.approver_id is not None and approver_id != ticket.approver_id:
                raise TicketPermissionError("Cannot replace the required approver")
        else:
            approver_id = ticket.approver_id
        next_assignee = reviewer_id or ticket.assignee
        artifacts = self.list_artifacts(ticket_id)
        if artifact_id is None and artifacts:
            artifact_id = artifacts[-1].id
        if artifact_id is not None and not any(a.id == artifact_id for a in artifacts):
            raise NotFoundError("Review artifact must belong to this ticket")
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
                "reviewer_requested": reviewer_id is not None,
                "approver_id": approver_id,
                "submitter_id": actor_id,
                "artifact_id": artifact_id,
                "review_revision": ticket.review_revision + 1,
            },
            expected_version=expected_version,
            _execution=_execution,
            assignee=next_assignee,
            submitter_id=actor_id,
            reviewer_id=reviewer_id,
            review_revision=ticket.review_revision + 1,
            review_artifact_id=artifact_id,
            approver_id=approver_id,
            approval_granted=None,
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
        _execution: Execution | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        ticket = self._require_ticket(ticket_id)
        if ticket.status != TicketStatus.IN_REVIEW:
            raise InvalidTransitionError(f"Ticket '{ticket_id}' must be in_review to request changes")
        _check_version(ticket, expected_version)
        ticket.require_reviewer(actor_id)
        if (ticket.review_artifact_id or ticket.approver_id is not None) and expected_version is None:
            raise ConcurrencyError("Requesting changes requires the displayed review version")
        target = assignee_id or ticket.submitter_id or ticket.assignee
        self._authorize(Action.REQUEST_CHANGES, actor_id, ticket, target)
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
                "assignee": target,
                "review_revision": ticket.review_revision,
                "artifact_id": ticket.review_artifact_id,
            },
            expected_version=expected_version,
            _execution=_execution,
            assignee=target,
            approval_granted=None,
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
        _execution: Execution | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        ticket = self._require_ticket(ticket_id)
        self._authorize(Action.RESOLVE, actor_id, ticket, None)
        if ticket.status not in TERMINAL_STATUSES:
            _check_version(ticket, expected_version)
            ticket.require_acceptance(actor_id)
            if ticket.status == TicketStatus.IN_REVIEW and expected_version is None and (
                ticket.review_artifact_id or ticket.approver_id is not None
            ):
                raise ConcurrencyError("Acceptance requires the displayed review version")
        return self._transition(
            ticket,
            TicketStatus.DONE,
            actor_id=actor_id,
            event_type=EventType.STATUS_CHANGED,
            payload={
                "from": ticket.status.value,
                "to": TicketStatus.DONE.value,
                "summary": summary,
                "accepted_artifact_id": ticket.review_artifact_id,
                "review_revision": ticket.review_revision,
            },
            expected_version=expected_version,
            _execution=_execution,
            waiting_for=None,
            pending_prompt=None,
            result_summary=summary,
            accepted_artifact_id=ticket.review_artifact_id,
        )

    def fail(
        self,
        ticket_id: str,
        *,
        actor_id: str,
        reason: str,
        expected_version: int | None = None,
        _execution: Execution | None = None,
    ) -> Ticket:
        self._require_participant(actor_id)
        ticket = self._require_ticket(ticket_id)
        self._authorize(Action.FAIL, actor_id, ticket, None)
        return self._transition(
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
            _execution=_execution,
            waiting_for=None,
            pending_prompt=None,
            result_summary=reason,
        )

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
        self._authorize(Action.CANCEL, actor_id, ticket, None)
        return self._transition(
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

    def check_expired_tickets(self, *, actor_id: str = "system") -> list[Ticket]:
        """Scan overdue tickets. EscalationError contains failed and successful outcomes."""
        failures: dict[str, TicketError] = {}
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
            except ConcurrencyError:
                # Another command changed this snapshot. Re-evaluate on the next scan.
                continue
            except (InvalidTransitionError, GuardrailError, NotFoundError, TicketPermissionError) as exc:
                failures[ticket.id] = exc
        if failures:
            raise EscalationError(failures, escalated)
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

    def _notify_parent_legacy(self, child: Ticket) -> None:
        """Best-effort notification for stores without atomic completion."""
        if not child.wake_parent_on_done or child.parent_id is None:
            return
        parent = self.store.get_ticket(child.parent_id)
        if parent is None or parent.status in TERMINAL_STATUSES:
            return
        self.store.append_event(
            parent.id,
            actor_id=child.assignee or child.created_by,
            event_type=EventType.CHILD_COMPLETED,
            payload=child_completion_payload(child),
        )
        self._notify_ticket_update()
        if parent.status != TicketStatus.WAITING_INPUT:
            self._maybe_dispatch(parent.id)

    def _durable_store(self) -> SQLiteTicketStore:
        if self._queue is None:
            raise TicketError("This operation requires durable SQLite scheduling")
        return self._queue

    def list_executions(self, ticket_id: str | None = None) -> list[Execution]:
        return self._durable_store().list_executions(ticket_id)

    def list_attempts(self, execution_id: str) -> list[Attempt]:
        return self._durable_store().list_attempts(execution_id)

    def resume_ticket(self, ticket_id: str, *, actor_id: str, expected_version: int) -> TicketEvent:
        """Explicitly request work for a runnable ticket, including a migrated one."""
        self._require_participant(actor_id)
        self._authorize(Action.RESUME, actor_id, self._require_ticket(ticket_id))
        if type(expected_version) is not int or not 1 <= expected_version < 2**63:
            raise ConcurrencyError("expected_version must be a positive integer")
        event = self._durable_store().resume_ticket(ticket_id, actor_id, expected_version)
        self._maybe_dispatch(ticket_id)
        return event

    def run_pending(self) -> int:
        """Process one ready snapshot. Call again after new events or retry deadlines."""
        with self._lifecycle:
            if self._closing:
                return 0
            ready = self._durable_store().pending_executions()
        return sum(self._run_execution(candidate) for candidate in ready)

    def _run_execution(self, candidate: Execution) -> bool:
        handler = self._handlers.get(candidate.assignee)
        if handler is None:
            return False
        store = self._durable_store()
        with self._lifecycle:
            if self._closing:
                return False
            if self._policy is not None:
                snapshot = self._require_ticket(candidate.ticket_id)
                self._authorize(Action.CLAIM, candidate.assignee, snapshot, candidate.assignee)
            started = store.start_execution(
                candidate,
                worker_id=self._worker_id,
                lease_seconds=self._lease_seconds,
                max_attempts=self._max_attempts,
            )
            if started is None:
                return False
            self._active_calls += 1
        execution, ticket = started
        stop = threading.Event()

        def maintain_lease() -> None:
            while not stop.wait(self._lease_seconds / 3):
                try:
                    if not store.renew_execution(execution, self._lease_seconds):
                        return
                except Exception:
                    logger.exception("Could not renew execution %s", execution.id)
                    return

        renewer = threading.Thread(target=maintain_lease, daemon=True, name="ticket-lease")
        try:
            renewer.start()
            self._notify_ticket_update()
            self._invoke_handler(handler, ticket, execution)
            if self.auto_dispatch and store.pending_executions(ticket.id):
                self._maybe_dispatch(ticket.id)
            return True
        finally:
            stop.set()
            if renewer.ident is not None:
                renewer.join()
            with self._lifecycle:
                self._active_calls -= 1
                self._lifecycle.notify_all()

    def process_ticket(self, ticket_id: str) -> None:
        """In durable mode only a committed request can start a turn."""
        if self._queue is not None:
            with self._lifecycle:
                if self._closing:
                    return
                ready = self._queue.pending_executions(ticket_id)
            if ready:
                self._run_execution(ready[0])
            return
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

        self._invoke_handler(handler, ticket)

    def _invoke_handler(
        self, handler: AgentHandler, ticket: Ticket, execution: Execution | None = None
    ) -> None:
        assert ticket.assignee is not None
        ctx = TicketContext(self, ticket, agent_id=ticket.assignee, execution=execution)
        error = None
        previous = getattr(self._handling, "active", False)
        self._handling.active = True
        try:
            result = handler(ctx)
            if inspect.isawaitable(result) or inspect.isasyncgen(result) or inspect.isgenerator(result):
                if inspect.iscoroutine(result) or inspect.isgenerator(result):
                    result.close()
                raise TypeError("Agent handlers must complete synchronously")
        except (TicketPermissionError, ConcurrencyError) as exc:
            # A rejected command must not turn into an implicit ticket failure.
            logger.exception("Rejected operation by agent '%s' on '%s'", ticket.assignee, ticket.id)
            error = str(exc)
        except Exception as exc:
            if (
                isinstance(exc, RetryableError)
                and execution is not None
                and self._durable_store().retry_execution(execution, str(exc), self._retry_delay)
            ):
                return
            logger.exception("Agent '%s' failed on ticket '%s'", ticket.assignee, ticket.id)
            try:
                error = f"Agent exception: {exc}"
                ctx.fail(error)
            except (ConcurrencyError, InvalidTransitionError, TicketPermissionError):
                # A newer turn owns the outcome, even if it has the same assignee.
                pass
        finally:
            self._handling.active = previous
            ctx._closed = True
        if execution is not None:
            # A context transition already closed its execution in that transaction.
            self._durable_store().finish_execution(execution, error)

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
        if getattr(self._handling, "active", False):
            raise TicketError("Close the hub outside its handlers")
        with self._lifecycle:
            self._closing = True
        self._runtime.close(wait=True)
        with self._lifecycle:
            self._lifecycle.wait_for(lambda: not self._active_calls)
            self.store.close()
