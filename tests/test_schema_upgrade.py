"""Upgrade the original 0.2 layout without assuming that open work needs a turn."""

import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from agent_ticket import (
    EventType,
    SchemaError,
    SQLiteTicketStore,
    TicketHub,
    TicketPermissionError,
    TicketStatus,
    _schema,
)


class SchemaUpgradeTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "tickets.db"
        dump = Path(__file__).with_name("fixtures") / "legacy_0_2.sql"
        with closing(sqlite3.connect(self.path)) as db:
            db.executescript(dump.read_text())

    def test_upgrade_reopen_and_explicit_legacy_resume(self):
        store = SQLiteTicketStore(self.path, durable=True)
        try:
            snapshots = store.list_tickets()
            self.assertEqual(len(snapshots), 2)
            self.assertEqual(store.list_executions(), [])
        finally:
            store.close()
        hub = TicketHub(db_path=str(self.path), auto_dispatch=False)
        self.addCleanup(hub.close)
        self.assertTrue(hub.durable)
        self.assertEqual(hub.list_tickets(), snapshots)
        (waiting,) = hub.list_tickets(status=TicketStatus.WAITING_INPUT)
        (idle,) = hub.list_tickets(status=TicketStatus.IN_PROGRESS)
        self.assertEqual(len(idle.id), 12)
        self.assertEqual(waiting.pending_prompt, "Ready?")
        self.assertEqual(hub.list_events(waiting.id)[2].payload["text"], "old comment")
        (artifact,) = hub.list_artifacts(waiting.id)
        self.assertEqual(artifact.content, "legacy data")
        self.assertIsNone(artifact.execution_id)
        self.assertTrue(all(e.execution_id is None for e in hub.list_events(waiting.id)))
        hub.provide_input(waiting.id, actor_id="owner", expected_version=waiting.version, reply="yes")
        self.assertEqual([e.ticket_id for e in hub.list_executions()], [waiting.id])
        hub.resume_ticket(idle.id, actor_id="owner", expected_version=idle.version)
        self.assertEqual([e.ticket_id for e in hub.list_executions()], [waiting.id, idle.id])

    def test_v4_rejection_survives_upgrade_and_later_clarification(self):
        with closing(sqlite3.connect(self.path)) as db:
            for statement in _schema._EXECUTIONS + _schema._RECOVERY + _schema._REVIEW:
                db.execute(statement)
            _schema._index_replies(db)
            db.execute("PRAGMA user_version=4")
            ticket_id, = db.execute("SELECT id FROM tickets WHERE title='waiting'").fetchone()
            db.execute(
                """UPDATE tickets SET status='in_review', review_revision=1, waiting_for=NULL,
                   pending_prompt=NULL, version=version+3 WHERE id=?""", (ticket_id,)
            )
            for seq, payload in [(6, {"approved": False}), (7, {"reply": "clarification"})]:
                db.execute(
                    """INSERT INTO ticket_events
                       (id,ticket_id,seq,actor_id,event_type,payload_json,created_at)
                       VALUES (?,?,?,'owner','input_provided',?,'2025-01-01')""",
                    (f"old-{seq}", ticket_id, seq, json.dumps(payload)),
                )
            db.commit()
        with closing(TicketHub(db_path=str(self.path), auto_dispatch=False)) as hub:
            self.assertEqual(hub.get_ticket(ticket_id).approver_id, "owner")
            with self.assertRaises(TicketPermissionError):
                hub.resolve(ticket_id, actor_id="agent", summary="done")

    def test_failure_after_ddl_rolls_back_entire_upgrade(self):
        broken = _schema._EXECUTIONS + ("INSERT INTO missing_table VALUES (1)",)
        with (
            patch.object(_schema, "_EXECUTIONS", broken),
            self.assertRaisesRegex(sqlite3.OperationalError, "missing_table"),
        ):
            SQLiteTicketStore(self.path, durable=True)
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 0)
            self.assertFalse(db.execute("SELECT 1 FROM sqlite_master WHERE name='executions'").fetchone())
            for table in ("artifacts", "ticket_events"):
                self.assertNotIn("execution_id", [r[1] for r in db.execute(f"PRAGMA table_info({table})")])
        with closing(SQLiteTicketStore(self.path)) as store:
            self.assertFalse(store.durable)
            self.assertEqual(len(store.list_tickets()), 2)

    def test_unknown_schema_is_rejected_before_file_changes(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("PRAGMA user_version=999")
        before = self.path.read_bytes()
        with self.assertRaises(SchemaError):
            SQLiteTicketStore(self.path, durable=True)
        self.assertEqual(self.path.read_bytes(), before)

    def test_mode_cannot_be_silently_bypassed_by_older_open_connection(self):
        with closing(SQLiteTicketStore(self.path)) as old:
            with closing(SQLiteTicketStore(self.path, durable=True)) as current:
                self.assertTrue(current.durable)
            with self.assertRaises(SchemaError):
                old.append_event(old.list_tickets()[0].id, "owner", EventType.COMMENT)
            with self.assertRaises(SchemaError):
                SQLiteTicketStore(self.path, durable=False)

    def test_unversioned_lookalike_is_rejected_without_modification(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("ALTER TABLE artifacts RENAME COLUMN content TO legacy_blob")
        before = self.path.read_bytes()
        with self.assertRaises(SchemaError):
            SQLiteTicketStore(self.path)
        self.assertEqual(self.path.read_bytes(), before)

    def test_phase_two_receipts_and_stranded_execution_migration(self):
        with closing(sqlite3.connect(self.path)) as db:
            for statement in _schema._EXECUTIONS:
                db.execute(statement)
            db.execute("UPDATE ticket_settings SET durable=1")
            db.execute("PRAGMA user_version=1")
            waiting, version = db.execute("SELECT id,version FROM tickets WHERE title='waiting'").fetchone()
            db.execute(
                """UPDATE tickets SET version=version+1, status='in_progress',
                          waiting_for=NULL, pending_prompt=NULL WHERE id=?""",
                (waiting,),
            )
            db.execute(
                """INSERT INTO ticket_events
                          (id,ticket_id,seq,actor_id,event_type,payload_json,created_at)
                          VALUES ('old_reply',?,6,'owner','input_provided',?, '2025-01-01')""",
                (waiting, json.dumps({"reply": "yes", "request_version": version})),
            )
            db.execute(
                """INSERT INTO executions
                          (id,ticket_id,assignee,ticket_version,trigger_event_id,through_seq,status,created_at)
                          VALUES ('stranded',?,'agent',?,'old_reply',6,'running','2025-01-01')""",
                (waiting, version + 1),
            )
            db.commit()
        with closing(TicketHub(db_path=str(self.path), auto_dispatch=False)) as hub:
            receipt = hub.provide_input(waiting, actor_id="owner", expected_version=version, reply="yes")
            self.assertEqual(receipt.version, version + 1)
            self.assertEqual(hub.store.find_reply(waiting, version).id, "old_reply")
            self.assertEqual(hub.list_artifacts(waiting)[0].revision, 1)
            (execution,) = hub.list_executions(waiting)
            self.assertIn("reconciliation", execution.error)
            self.assertEqual(hub.store.pending_executions(), [])
            self.assertEqual(hub.store._conn.execute("PRAGMA foreign_key_check").fetchall(), [])
