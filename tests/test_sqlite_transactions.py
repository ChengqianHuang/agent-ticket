"""SQLite write boundaries observed by independent SDK clients."""

import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from threading import Barrier
from unittest.mock import patch

from agent_ticket import EventType, TicketHub, TicketStatus


class SQLiteTransactionTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = str(Path(directory.name) / "tickets.db")
        self.hub = self.open_hub()
        self.hub.register_human("alice", "Alice")

    def open_hub(self):
        hub = TicketHub(db_path=self.path, auto_dispatch=False)
        self.addCleanup(hub.close)
        return hub

    def test_independent_writers_append_every_comment_once(self):
        ticket = self.hub.create_ticket("Review", "Discuss", created_by="alice")
        writers = [self.open_hub() for _ in range(4)]
        start = Barrier(len(writers), timeout=10)

        def write_comments(writer, client):
            start.wait()
            for number in range(100):
                client.comment(ticket.id, actor_id="alice", text=f"{writer}-{number}")

        with ThreadPoolExecutor(max_workers=len(writers)) as pool:
            futures = [pool.submit(write_comments, i, client) for i, client in enumerate(writers)]
            for future in futures:
                future.result()

        events = self.hub.list_events(ticket.id)
        self.assertEqual([event.seq for event in events], list(range(1, 402)))
        self.assertCountEqual(
            [event.payload["text"] for event in events if event.event_type == EventType.COMMENT],
            [f"{writer}-{number}" for writer in range(4) for number in range(100)],
        )

    def test_write_returns_its_own_snapshot_even_if_another_client_acts_at_commit(self):
        # Run the other client precisely between commit and the writer returning.
        class InterleavedConnection(sqlite3.Connection):
            after_commit = None

            def __exit__(self, *args):
                result = super().__exit__(*args)
                if args[0] is None and self.after_commit:
                    self.after_commit()
                return result

        connect = partial(sqlite3.connect, factory=InterleavedConnection)
        with patch("agent_ticket.store.sqlite3.connect", connect):
            writer = self.open_hub()

        def claim_created_ticket():
            ticket, = self.hub.list_tickets()
            self.hub.claim(ticket.id, actor_id="alice")

        writer.store._conn.after_commit = claim_created_ticket
        created = writer.create_ticket("Review", "Discuss", created_by="alice")
        self.assertEqual((created.status, created.version), (TicketStatus.OPEN, 1))
        writer.store._conn.after_commit = lambda: self.hub.resolve(
            created.id, actor_id="alice", summary="Accepted"
        )
        reviewed = writer.submit_review(created.id, actor_id="alice", summary="Ready")
        self.assertEqual((reviewed.status, reviewed.version), (TicketStatus.IN_REVIEW, 3))
        self.assertEqual(self.hub.get_ticket(created.id).status, TicketStatus.DONE)
