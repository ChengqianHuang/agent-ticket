"""Reusable atomic completion checks. Supply an empty store and a fault injector."""

import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from threading import Barrier
from unittest.mock import patch

from agent_ticket import (
    AtomicCompletionStore,
    ConcurrencyError,
    EventType,
    InvalidTransitionError,
    SQLiteTicketStore,
    TicketEvent,
    TicketHub,
    TicketStatus,
)


class CompletionContract:
    """Mix into a TestCase implementing open_store() and reject_parent_event()."""

    def setUp(self):
        super().setUp()
        self.store = self.open_store()
        self.assertIsInstance(self.store, AtomicCompletionStore)
        self.hub = TicketHub(store=self.store, auto_dispatch=False, require_atomic_completion=True)
        self.addCleanup(self.hub.close)
        self.hub.register_human("owner", "Owner")
        self.hub.register_agent("worker", "Worker")
        self.parent = self.hub.create_ticket("Parent", "Collect", created_by="owner")

    def child(self, *, wake=True):
        child = self.hub.spawn_subticket(
            self.parent.id, title="Child", goal="Work", created_by="owner",
            assignee="worker", wake_parent_on_done=wake,
        )
        return self.hub.claim(child.id, actor_id="worker")

    def notifications(self):
        return [
            event for event in self.hub.list_events(self.parent.id)
            if event.event_type == EventType.CHILD_COMPLETED
        ]

    def test_child_outcomes_and_parent_events(self):
        for command, status, field in [
            (self.hub.resolve, TicketStatus.DONE, "summary"),
            (self.hub.fail, TicketStatus.FAILED, "reason"),
            (self.hub.cancel, TicketStatus.CANCELLED, "reason"),
        ]:
            with self.subTest(status=status):
                child = self.child()
                result = command(child.id, actor_id="worker", **{field: "outcome"})
                self.assertEqual(result, self.store.get_ticket(child.id))
                self.assertEqual(result.version, child.version + 1)
                self.assertEqual(result.status, status)
                self.assertEqual(self.store.list_events(child.id)[-1].payload[field], "outcome")
                event = self.notifications()[-1]
                self.assertEqual(event.actor_id, "worker")
                self.assertEqual(event.payload, {
                    "child_id": child.id, "child_title": child.title,
                    "child_status": status.value, "result_summary": "outcome",
                })
        self.assertEqual([event.seq for event in self.notifications()], [2, 3, 4])
        self.assertEqual(self.store.get_ticket(self.parent.id), self.parent)

    def test_failed_parent_insert_rolls_back_then_retry_succeeds(self):
        child = self.child()
        before = self.store.list_events(child.id)
        with patch.object(self.hub, "_maybe_dispatch") as dispatch:
            with self.reject_parent_event():
                self.hub.resolve(child.id, actor_id="worker", summary="ready")
            dispatch.assert_not_called()
            self.assertEqual(self.store.get_ticket(child.id), child)
            self.assertEqual(self.store.list_events(child.id), before)
            self.assertEqual(self.notifications(), [])
            self.hub.resolve(
                child.id, actor_id="worker", summary="ready", expected_version=child.version
            )
            dispatch.assert_called_once_with(self.parent.id)
        self.assertEqual(len(self.notifications()), 1)
        self.assertEqual(len(self.store.list_events(child.id)), len(before) + 1)

    def test_waiting_parent_records_event_without_resuming(self):
        child = self.child()
        waiting = self.hub.request_input(
            self.parent.id, actor_id="owner", target_id="owner", prompt="Proceed?"
        )
        with patch.object(self.hub, "_maybe_dispatch") as dispatch:
            self.hub.resolve(child.id, actor_id="worker", summary="ready")
            dispatch.assert_not_called()
        self.assertEqual(self.hub.list_inbox("owner"), [waiting])
        self.assertEqual(len(self.notifications()), 1)

    def test_disabled_and_closed_parents_receive_no_event(self):
        disabled = self.child(wake=False)
        child = self.child()
        with patch.object(self.hub, "_maybe_dispatch") as dispatch:
            self.hub.resolve(disabled.id, actor_id="worker", summary="quiet")
            self.hub.cancel(self.parent.id, actor_id="owner")
            self.hub.fail(child.id, actor_id="worker", reason="late")
            dispatch.assert_not_called()
        self.assertEqual(self.notifications(), [])

    def test_store_checks_event_and_version_and_uses_persisted_parent(self):
        child = self.child()
        events = self.store.list_events(child.id)
        outcome = replace(
            child, status=TicketStatus.DONE, result_summary="done",
            parent_id=None, wake_parent_on_done=False,
        )
        event = TicketEvent(
            id="evt_completion", ticket_id=child.id, seq=0, actor_id="worker",
            event_type=EventType.STATUS_CHANGED,
            payload={"from": child.status.value, "to": TicketStatus.DONE.value, "summary": "done"},
        )
        with self.assertRaises(ConcurrencyError):
            self.store.complete_ticket(outcome, expected_version=child.version - 1, event=event)
        with self.assertRaises(ValueError):
            self.store.complete_ticket(
                outcome, expected_version=child.version,
                event=replace(event, payload={**event.payload, "summary": "unrelated"}),
            )
        self.assertEqual(self.store.get_ticket(child.id), child)
        self.assertEqual(self.store.list_events(child.id), events)
        self.assertEqual(self.notifications(), [])

        result = self.store.complete_ticket(outcome, expected_version=child.version, event=event)
        self.assertEqual(result.ticket.parent_id, self.parent.id)
        self.assertTrue(result.ticket.wake_parent_on_done)
        self.assertEqual(result.parent_to_dispatch, self.parent.id)
        self.assertEqual(len(self.notifications()), 1)


class SQLiteCompletionTests(CompletionContract, unittest.TestCase):
    def open_store(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = str(Path(directory.name) / "completion.db")
        return SQLiteTicketStore(self.path)

    @contextmanager
    def reject_parent_event(self):
        self.store._conn.execute("""
            CREATE TEMP TRIGGER reject_notification BEFORE INSERT ON ticket_events
            WHEN NEW.event_type = 'child_completed'
            BEGIN SELECT RAISE(ABORT, 'parent notification failed'); END
        """)
        try:
            with self.assertRaisesRegex(sqlite3.IntegrityError, "parent notification failed"):
                yield
        finally:
            self.store._conn.execute("DROP TRIGGER reject_notification")

    def test_dispatch_observes_committed_outcome_from_independent_connection(self):
        child = self.child()
        reader = SQLiteTicketStore(self.path)
        self.addCleanup(reader.close)
        seen = []

        def observe(parent_id):
            seen.append((reader.get_ticket(child.id).status, reader.list_events(parent_id)[-1].event_type))

        with patch.object(self.hub, "_maybe_dispatch", observe):
            self.hub.resolve(child.id, actor_id="worker", summary="ready")
        self.assertEqual(seen, [(TicketStatus.DONE, EventType.CHILD_COMPLETED)])

    def test_competing_outcomes_commit_one_child_and_parent_event(self):
        child = self.child()
        second = TicketHub(db_path=self.path, auto_dispatch=False)
        self.addCleanup(second.close)
        barrier = Barrier(2, timeout=5)

        def compete(hub, command, **kwargs):
            commit = hub.store.complete_ticket

            def synchronized_commit(*args, **options):
                barrier.wait()
                return commit(*args, **options)

            with patch.object(hub.store, "complete_ticket", synchronized_commit):
                try:
                    return command(child.id, actor_id="worker", **kwargs)
                except ConcurrencyError:
                    return None

        with ThreadPoolExecutor(max_workers=2) as pool:
            done = pool.submit(compete, self.hub, self.hub.resolve, summary="done")
            failed = pool.submit(compete, second, second.fail, reason="failed")
            results = [done.result(), failed.result()]

        winner, = [result for result in results if result is not None]
        self.assertEqual(winner, second.get_ticket(child.id))
        self.assertEqual(winner.version, child.version + 1)
        self.assertEqual(len(second.list_events(child.id)), 3)
        notification, = self.notifications()
        self.assertEqual(notification.payload["child_status"], winner.status.value)
        self.assertEqual(notification.payload["result_summary"], winner.result_summary)

    def test_parent_eligibility_is_checked_when_the_write_begins(self):
        child = self.child()
        other = TicketHub(db_path=self.path, auto_dispatch=False)
        self.addCleanup(other.close)
        commit = self.store.complete_ticket

        def close_parent_then_commit(*args, **kwargs):
            other.cancel(self.parent.id, actor_id="owner")
            return commit(*args, **kwargs)

        with patch.object(self.store, "complete_ticket", close_parent_then_commit):
            result = self.hub.resolve(child.id, actor_id="worker", summary="done")
        self.assertEqual(result.status, TicketStatus.DONE)
        self.assertEqual(self.notifications(), [])


class LegacyStoreTests(unittest.TestCase):
    def test_legacy_store_is_usable_unless_atomic_completion_is_required(self):
        backend = SQLiteTicketStore()

        class LegacyStore:
            def __getattr__(self, name):
                if name == "complete_ticket":
                    raise AttributeError(name)
                return getattr(backend, name)

        store = LegacyStore()
        with self.assertRaisesRegex(TypeError, "AtomicCompletionStore"):
            TicketHub(store=store, require_atomic_completion=True)
        hub = TicketHub(store=store, auto_dispatch=False)
        self.addCleanup(hub.close)
        hub.register_human("owner", "Owner")
        parent = hub.create_ticket("Parent", "Collect", created_by="owner")
        child = hub.spawn_subticket(parent.id, title="Child", goal="Work", created_by="owner")
        cancelled = hub.cancel(child.id, actor_id="owner")
        self.assertEqual(hub.get_ticket(child.id).status, TicketStatus.CANCELLED)
        self.assertEqual(hub.list_events(parent.id)[-1].event_type, EventType.CHILD_COMPLETED)
        history = hub.list_events(child.id)
        notifications = hub.list_events(parent.id)
        with self.assertRaises(InvalidTransitionError):
            hub.cancel(child.id, actor_id="owner", reason="replacement")
        self.assertEqual(hub.get_ticket(child.id), cancelled)
        self.assertEqual(hub.list_events(child.id), history)
        self.assertEqual(hub.list_events(parent.id), notifications)
