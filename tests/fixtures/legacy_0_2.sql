-- SQLite dump produced with agent-ticket 0.2.0 (050e42f).
BEGIN TRANSACTION;
CREATE TABLE artifacts (
                    id TEXT PRIMARY KEY,
                    ticket_id TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
                    name TEXT NOT NULL,
                    mime_type TEXT NOT NULL,
                    content TEXT NOT NULL,
                    created_by TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
INSERT INTO "artifacts" VALUES('art_2e2149ae80','tkt_0429e250','old.md','text/markdown','legacy data','agent','2026-12-13T00:43:52.275541+00:00');
CREATE TABLE participants (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    skills_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
INSERT INTO "participants" VALUES('owner','Owner','human','[]','2026-12-13T00:43:52.274863+00:00');
INSERT INTO "participants" VALUES('agent','Agent','agent','[]','2026-12-13T00:43:52.274991+00:00');
CREATE TABLE ticket_events (
                    id TEXT PRIMARY KEY,
                    ticket_id TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
                    seq INTEGER NOT NULL,
                    actor_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE(ticket_id, seq)
                );
INSERT INTO "ticket_events" VALUES('evt_472b4fbf83c4','tkt_0429e250',1,'owner','created','{"title": "waiting", "assignee": "agent", "parent_id": null, "depth": 0}','2026-12-13T00:43:52.275073+00:00');
INSERT INTO "ticket_events" VALUES('evt_eb8e25d81fad','tkt_0429e250',2,'agent','status_changed','{"from": "open", "to": "in_progress"}','2026-12-13T00:43:52.275304+00:00');
INSERT INTO "ticket_events" VALUES('evt_5400e172ebcd','tkt_0429e250',3,'agent','comment','{"text": "old comment"}','2026-12-13T00:43:52.275467+00:00');
INSERT INTO "ticket_events" VALUES('evt_a0d46c838143','tkt_0429e250',4,'agent','artifact_added','{"artifact_id": "art_2e2149ae80", "name": "old.md", "mime_type": "text/markdown"}','2026-12-13T00:43:52.275545+00:00');
INSERT INTO "ticket_events" VALUES('evt_07997f7e9f94','tkt_0429e250',5,'agent','input_requested','{"prompt": "Ready?", "target_id": "owner", "metadata": {}}','2026-12-13T00:43:52.275671+00:00');
INSERT INTO "ticket_events" VALUES('evt_a2e1c1d224c5','tkt_3532b817',1,'owner','created','{"title": "idle", "assignee": "agent", "parent_id": null, "depth": 0}','2026-12-13T00:43:52.275803+00:00');
INSERT INTO "ticket_events" VALUES('evt_f7bce3af7ca3','tkt_3532b817',2,'agent','status_changed','{"from": "open", "to": "in_progress"}','2026-12-13T00:43:52.275949+00:00');
CREATE TABLE tickets (
                    id TEXT PRIMARY KEY,
                    parent_id TEXT REFERENCES tickets(id),
                    title TEXT NOT NULL,
                    goal TEXT NOT NULL,
                    context_json TEXT NOT NULL,
                    created_by TEXT NOT NULL,
                    assignee TEXT,
                    waiting_for TEXT,
                    pending_prompt TEXT,
                    status TEXT NOT NULL,
                    depth INTEGER NOT NULL,
                    hops INTEGER NOT NULL,
                    max_depth INTEGER NOT NULL,
                    max_hops INTEGER NOT NULL,
                    ttl_seconds INTEGER,
                    expires_at TEXT,
                    escalation_target TEXT,
                    wake_parent_on_done INTEGER NOT NULL,
                    version INTEGER NOT NULL,
                    result_summary TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
INSERT INTO "tickets" VALUES('tkt_0429e250',NULL,'waiting','legacy','{}','owner','agent','owner','Ready?','waiting_input',0,0,3,5,NULL,NULL,'owner',1,3,NULL,'2026-12-13T00:43:52.275073+00:00','2026-12-13T00:43:52.275673+00:00');
INSERT INTO "tickets" VALUES('tkt_3532b817',NULL,'idle','legacy','{}','owner','agent',NULL,NULL,'in_progress',0,0,3,5,NULL,NULL,'owner',1,2,NULL,'2026-12-13T00:43:52.275803+00:00','2026-12-13T00:43:52.275950+00:00');
CREATE INDEX idx_tickets_status ON tickets(status);
CREATE INDEX idx_tickets_assignee ON tickets(assignee);
CREATE INDEX idx_tickets_waiting_for ON tickets(waiting_for);
CREATE INDEX idx_tickets_parent ON tickets(parent_id);
CREATE INDEX idx_events_ticket_seq ON ticket_events(ticket_id, seq);
CREATE INDEX idx_artifacts_ticket ON artifacts(ticket_id);
COMMIT;
