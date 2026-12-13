"""Cursor reads and reply retries must not materialize unrelated history."""

import unittest
from unittest.mock import patch

from agent_ticket import ConcurrencyError, TicketHub, TicketValidationError


class HistoryTests(unittest.TestCase):
    def test_cursor_and_indexed_replay(self):
        hub = TicketHub(auto_dispatch=False)
        self.addCleanup(hub.close)
        hub.register_human("owner", "Owner")
        ticket = hub.create_ticket("History", "Read", created_by="owner")
        waiting = hub.request_input(ticket.id, actor_id="owner", target_id="owner", prompt="Ready?")
        reply = {"actor_id": "owner", "reply": "yes", "expected_version": waiting.version}
        hub.provide_input(ticket.id, **reply)
        for i in range(50):
            hub.comment(ticket.id, actor_id="owner", text=str(i))
        events = hub.list_events(ticket.id)
        self.assertEqual(hub.list_events(ticket.id, after_seq=3, limit=4), events[3:7])
        self.assertEqual(hub.list_events(ticket.id, after_seq=53), [])
        self.assertEqual(hub.list_events(ticket.id, limit=0), [])
        for options in ({"after_seq": -1}, {"limit": True}, {"limit": 1.2}):
            with self.assertRaises(TicketValidationError):
                hub.list_events(ticket.id, **options)
        with patch.object(hub.store, "list_events", side_effect=AssertionError("unexpected scan")):
            hub.provide_input(ticket.id, **reply)
            with self.assertRaises(ConcurrencyError):
                hub.provide_input(ticket.id, **{**reply, "reply": "no"})
        self.assertEqual(hub.list_events(ticket.id), events)
