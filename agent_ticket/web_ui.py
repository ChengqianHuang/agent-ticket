"""Zero-dependency embedded Web Kanban & Human-in-the-Loop approval console."""

from __future__ import annotations

import json
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, TYPE_CHECKING
from urllib.parse import urlparse

from .models import TicketError, TicketStatus

if TYPE_CHECKING:
    from .hub import TicketHub


_HTML_PAGE = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>agent-ticket Console</title>
<style>
  :root {
    --bg: #0b1020;
    --panel: #131a2e;
    --panel-2: #19223b;
    --border: #283457;
    --text: #e6ecf8;
    --muted: #93a4c8;
    --accent: #6ea8fe;
    --warn: #f59e0b;
    --ok: #22c55e;
    --bad: #ef4444;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    background: var(--bg);
    color: var(--text);
  }
  header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 14px 20px;
    border-bottom: 1px solid var(--border);
    background: var(--panel);
  }
  header h1 { margin: 0; font-size: 17px; letter-spacing: 0.2px; }
  header .sub { color: var(--muted); font-size: 12px; }
  .toolbar { display: flex; gap: 10px; align-items: center; }
  button, select, input, textarea {
    font: inherit;
    color: var(--text);
    background: var(--panel-2);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 6px 10px;
  }
  button { cursor: pointer; }
  button.primary { background: #2563eb; border-color: #3b82f6; }
  button.ok { background: #15803d; border-color: #22c55e; }
  button.bad { background: #b91c1c; border-color: #ef4444; }
  button:hover { filter: brightness(1.12); }
  main {
    display: grid;
    grid-template-columns: 1.65fr 1fr;
    gap: 16px;
    padding: 16px 20px;
    min-height: calc(100vh - 60px);
  }
  .board {
    display: grid;
    grid-template-columns: repeat(4, minmax(170px, 1fr));
    gap: 12px;
    align-items: start;
  }
  .col {
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 10px;
    min-height: 260px;
  }
  .col-title {
    font-size: 12px;
    font-weight: 600;
    text-transform: uppercase;
    color: var(--muted);
    margin-bottom: 10px;
    display: flex;
    justify-content: space-between;
  }
  .card {
    background: var(--panel-2);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 10px;
    margin-bottom: 8px;
    cursor: pointer;
    transition: border-color .15s;
  }
  .card:hover, .card.active { border-color: var(--accent); }
  .card.waiting { border-left: 3px solid var(--warn); }
  .card.done { border-left: 3px solid var(--ok); }
  .card.failed { border-left: 3px solid var(--bad); }
  .card-title { font-size: 13px; font-weight: 600; margin-bottom: 4px; }
  .meta { font-size: 11px; color: var(--muted); display: flex; flex-wrap: wrap; gap: 6px; }
  .pill {
    display: inline-block;
    padding: 1px 6px;
    border-radius: 999px;
    background: #222e4f;
    font-size: 11px;
  }
  .pill.human { background: #3b2a14; color: #fcd34d; }
  .pill.agent { background: #162e4d; color: #93c5fd; }
  .inspector {
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 14px;
    display: flex;
    flex-direction: column;
    gap: 12px;
  }
  .box {
    background: var(--panel-2);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 10px;
  }
  .box h3 { margin: 0 0 8px 0; font-size: 13px; color: var(--muted); }
  .alert {
    border: 1px solid var(--warn);
    background: rgba(245, 158, 11, 0.12);
    border-radius: 8px;
    padding: 10px;
  }
  .timeline { display: flex; flex-direction: column; gap: 6px; max-height: 260px; overflow: auto; }
  .evt { font-size: 12px; border-bottom: 1px dashed var(--border); padding-bottom: 6px; }
  pre {
    margin: 6px 0 0 0;
    white-space: pre-wrap;
    word-break: break-word;
    font-size: 12px;
    background: #0d1324;
    padding: 8px;
    border-radius: 6px;
  }
  .modal-backdrop {
    display: none;
    position: fixed;
    inset: 0;
    background: rgba(0, 0, 0, 0.6);
    align-items: center;
    justify-content: center;
  }
  .modal-backdrop.open { display: flex; }
  .modal {
    width: 440px;
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 16px;
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  @media (max-width: 1080px) {
    main { grid-template-columns: 1fr; }
    .board { grid-template-columns: repeat(2, minmax(150px, 1fr)); }
  }
</style>
</head>
<body>
<header>
  <div>
    <h1>agent-ticket Collaboration Console</h1>
    <div class="sub">Human ↔ Agent &amp; Agent ↔ Agent 异步工单看板（自动每 2 秒刷新）</div>
  </div>
  <div class="toolbar">
    <label class="sub">当前视角:</label>
    <select id="actorSelect"></select>
    <button class="primary" onclick="openNewModal()">+ 新建工单</button>
    <button onclick="refreshState()">刷新</button>
  </div>
</header>

<main>
  <section class="board" id="board"></section>
  <aside class="inspector" id="inspector">
    <div class="sub">点击左侧任意工单查看完整状态流、子工单、交付物，或处理待审批请求。</div>
  </aside>
</main>

<div class="modal-backdrop" id="newModal">
  <div class="modal">
    <h3 style="margin:0">创建新工单</h3>
    <input id="newTitle" placeholder="标题，例如：排查支付回调超时" />
    <textarea id="newGoal" rows="3" placeholder="目标与验收标准"></textarea>
    <label class="sub">指派给:</label>
    <select id="newAssignee"></select>
    <div style="display:flex; gap:8px; justify-content:flex-end;">
      <button onclick="closeNewModal()">取消</button>
      <button class="primary" onclick="submitNewTicket()">提交工单</button>
    </div>
  </div>
</div>

<script>
let state = { participants: [], tickets: [] };
let selectedTicketId = null;

function esc(str) {
  const d = document.createElement('div');
  d.textContent = str == null ? '' : String(str);
  return d.innerHTML;
}

function participantBadge(id) {
  if (!id) return '<span class="pill">未指派</span>';
  const p = state.participants.find(x => x.id === id);
  const kind = p ? p.kind : 'agent';
  const label = p ? `${p.name} (${p.id})` : id;
  return `<span class="pill ${esc(kind)}">${esc(label)}</span>`;
}

async function api(path, method = 'GET', body = null) {
  const opts = { method, headers: { 'Content-Type': 'application/json' } };
  if (body) opts.body = JSON.stringify(body);
  const res = await fetch(path, opts);
  const data = await res.json();
  if (!res.ok) throw new Error(data.error || 'Request failed');
  return data;
}

function syncActorSelectors() {
  const actorSel = document.getElementById('actorSelect');
  const assignSel = document.getElementById('newAssignee');
  const prevActor = actorSel.value;
  actorSel.innerHTML = '';
  assignSel.innerHTML = '<option value="">(不指定)</option>';
  state.participants.forEach(p => {
    const opt1 = document.createElement('option');
    opt1.value = p.id;
    opt1.textContent = `[${p.kind}] ${p.name} (${p.id})`;
    actorSel.appendChild(opt1);

    const opt2 = document.createElement('option');
    opt2.value = p.id;
    opt2.textContent = `[${p.kind}] ${p.name} (${p.id})`;
    assignSel.appendChild(opt2);
  });
  if (prevActor && state.participants.some(p => p.id === prevActor)) {
    actorSel.value = prevActor;
  } else {
    const firstHuman = state.participants.find(p => p.kind === 'human');
    if (firstHuman) actorSel.value = firstHuman.id;
  }
}

function renderBoard() {
  const columns = [
    { key: 'open', title: 'Open / 待接单', statuses: ['open'] },
    { key: 'in_progress', title: 'In Progress / 处理中', statuses: ['in_progress', 'in_review'] },
    { key: 'waiting_input', title: 'Waiting Input / 待人工或输入', statuses: ['waiting_input'] },
    { key: 'done', title: 'Closed / 已完成或终止', statuses: ['done', 'failed', 'cancelled'] },
  ];
  const board = document.getElementById('board');
  board.innerHTML = columns.map(col => {
    const items = state.tickets.filter(t => col.statuses.includes(t.status));
    const cards = items.map(t => {
      const cls = [
        'card',
        t.status === 'waiting_input' ? 'waiting' : '',
        t.status === 'done' ? 'done' : '',
        t.status === 'failed' ? 'failed' : '',
        t.id === selectedTicketId ? 'active' : ''
      ].join(' ');
      const parentTag = t.parent_id ? `<span class="pill">sub of ${esc(t.parent_id)}</span>` : '';
      return `
        <div class="${cls}" onclick="selectTicket('${esc(t.id)}')">
          <div class="card-title">${esc(t.title)}</div>
          <div class="meta">
            <span>${esc(t.id)}</span>
            <span>${esc(t.status)}</span>
            ${parentTag}
          </div>
          <div class="meta" style="margin-top:6px;">
            ${participantBadge(t.waiting_for || t.assignee)}
            <span>depth:${t.depth} hops:${t.hops}</span>
          </div>
        </div>
      `;
    }).join('');
    return `
      <div class="col">
        <div class="col-title"><span>${esc(col.title)}</span><span>${items.length}</span></div>
        ${cards || '<div class="sub">暂无工单</div>'}
      </div>
    `;
  }).join('');
}

async function selectTicket(id) {
  selectedTicketId = id;
  renderBoard();
  const detail = await api(`/api/tickets/${encodeURIComponent(id)}`);
  renderInspector(detail);
}

function renderInspector(detail) {
  const { ticket, events, artifacts, children } = detail;
  const el = document.getElementById('inspector');

  let actionBox = '';
  if (ticket.status === 'waiting_input') {
    actionBox = `
      <div class="alert">
        <strong>等待输入 / 人工审批</strong>
        <div style="margin:6px 0; font-size:13px;">${esc(ticket.pending_prompt || '')}</div>
        <div class="sub" style="margin-bottom:8px;">目标参与者: ${participantBadge(ticket.waiting_for)}</div>
        <textarea id="replyText" rows="2" style="width:100%; margin-bottom:8px;" placeholder="输入回复意见或审批说明..."></textarea>
        <div style="display:flex; gap:8px;">
          <button class="ok" onclick="submitInput('${esc(ticket.id)}', true)">批准 / 通过</button>
          <button class="bad" onclick="submitInput('${esc(ticket.id)}', false)">驳回</button>
          <button onclick="submitInput('${esc(ticket.id)}', null)">仅补充信息</button>
        </div>
      </div>
    `;
  } else if (!['done', 'failed', 'cancelled'].includes(ticket.status)) {
    actionBox = `
      <div class="box">
        <h3>添加评论</h3>
        <div style="display:flex; gap:6px;">
          <input id="commentText" style="flex:1;" placeholder="给当前工单留言..." />
          <button onclick="submitComment('${esc(ticket.id)}')">发送</button>
        </div>
      </div>
    `;
  }

  const artifactsHtml = artifacts.length
    ? artifacts.map(a => `
        <div style="margin-bottom:8px;">
          <div><strong>${esc(a.name)}</strong> <span class="sub">(${esc(a.mime_type)} by ${esc(a.created_by)})</span></div>
          <pre>${esc(a.content)}</pre>
        </div>
      `).join('')
    : '<div class="sub">暂无交付物</div>';

  const eventsHtml = events.map(e => `
    <div class="evt">
      <div><strong>#${e.seq} ${esc(e.event_type)}</strong> · ${esc(e.actor_id)} <span class="sub">${esc(e.created_at)}</span></div>
      <div class="sub">${esc(JSON.stringify(e.payload))}</div>
    </div>
  `).join('');

  const childrenHtml = children.length
    ? children.map(c => `<div class="sub">• <a href="#" style="color:var(--accent)" onclick="selectTicket('${esc(c.id)}');return false;">${esc(c.id)}</a> ${esc(c.title)} [${esc(c.status)}]</div>`).join('')
    : '<div class="sub">无子工单</div>';

  el.innerHTML = `
    <div>
      <div class="sub">${esc(ticket.id)} · v${ticket.version} · status: <strong>${esc(ticket.status)}</strong></div>
      <h2 style="margin:4px 0 6px 0; font-size:16px;">${esc(ticket.title)}</h2>
      <div style="font-size:13px;">${esc(ticket.goal)}</div>
      <div class="meta" style="margin-top:8px;">
        <span>创建: ${participantBadge(ticket.created_by)}</span>
        <span>指派: ${participantBadge(ticket.assignee)}</span>
      </div>
      ${ticket.result_summary ? `<div class="box" style="margin-top:8px;"><strong>结果摘要:</strong> ${esc(ticket.result_summary)}</div>` : ''}
    </div>
    ${actionBox}
    <div class="box"><h3>子工单 (${children.length})</h3>${childrenHtml}</div>
    <div class="box"><h3>交付物 (${artifacts.length})</h3>${artifactsHtml}</div>
    <div class="box"><h3>事件与讨论流 (${events.length})</h3><div class="timeline">${eventsHtml}</div></div>
  `;
}

async function submitInput(ticketId, approved) {
  const actorId = document.getElementById('actorSelect').value;
  const replyEl = document.getElementById('replyText');
  const reply = (replyEl && replyEl.value.trim()) || (approved === true ? 'Approved' : approved === false ? 'Rejected' : 'Updated');
  try {
    await api(`/api/tickets/${encodeURIComponent(ticketId)}/provide_input`, 'POST', {
      actor_id: actorId,
      reply,
      approved
    });
    await refreshState();
  } catch (err) {
    alert(err.message);
  }
}

async function submitComment(ticketId) {
  const actorId = document.getElementById('actorSelect').value;
  const text = document.getElementById('commentText').value.trim();
  if (!text) return;
  try {
    await api(`/api/tickets/${encodeURIComponent(ticketId)}/comment`, 'POST', {
      actor_id: actorId,
      text
    });
    await refreshState();
  } catch (err) {
    alert(err.message);
  }
}

function openNewModal() { document.getElementById('newModal').classList.add('open'); }
function closeNewModal() { document.getElementById('newModal').classList.remove('open'); }

async function submitNewTicket() {
  const createdBy = document.getElementById('actorSelect').value;
  const title = document.getElementById('newTitle').value.trim();
  const goal = document.getElementById('newGoal').value.trim();
  const assignee = document.getElementById('newAssignee').value || null;
  if (!title || !goal) { alert('请填写标题和目标'); return; }
  try {
    const res = await api('/api/tickets', 'POST', {
      title, goal, created_by: createdBy, assignee
    });
    closeNewModal();
    document.getElementById('newTitle').value = '';
    document.getElementById('newGoal').value = '';
    selectedTicketId = res.ticket.id;
    await refreshState();
  } catch (err) {
    alert(err.message);
  }
}

async function refreshState() {
  state = await api('/api/state');
  syncActorSelectors();
  renderBoard();
  if (selectedTicketId && state.tickets.some(t => t.id === selectedTicketId)) {
    const detail = await api(`/api/tickets/${encodeURIComponent(selectedTicketId)}`);
    renderInspector(detail);
  }
}

refreshState();
setInterval(() => {
  const activeTag = document.activeElement && document.activeElement.tagName;
  if (activeTag !== 'INPUT' && activeTag !== 'TEXTAREA') {
    refreshState().catch(() => {});
  }
}, 2000);
</script>
</body>
</html>
"""


def create_http_server(
    hub: TicketHub,
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to the given TicketHub."""

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_json(self, status: int, data: dict[str, Any]) -> None:
            raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _send_html(self, html: str) -> None:
            raw = html.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            return json.loads(raw.decode("utf-8"))

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path
            if path == "/":
                self._send_html(_HTML_PAGE)
                return
            if path == "/api/state":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "participants": [p.to_dict() for p in hub.list_participants()],
                        "tickets": [t.to_dict() for t in hub.list_tickets()],
                    },
                )
                return
            if path.startswith("/api/tickets/"):
                ticket_id = path[len("/api/tickets/") :].strip("/")
                ticket = hub.get_ticket(ticket_id)
                if ticket is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Ticket '{ticket_id}' not found"})
                    return
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ticket": ticket.to_dict(),
                        "events": [e.to_dict() for e in hub.list_events(ticket_id)],
                        "artifacts": [a.to_dict() for a in hub.list_artifacts(ticket_id)],
                        "children": [c.to_dict() for c in hub.list_tickets(parent_id=ticket_id)],
                    },
                )
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                body = self._read_json()
                if path == "/api/tickets":
                    ticket = hub.create_ticket(
                        title=body["title"],
                        goal=body["goal"],
                        created_by=body["created_by"],
                        assignee=body.get("assignee") or None,
                        parent_id=body.get("parent_id") or None,
                        context=body.get("context"),
                    )
                    self._send_json(HTTPStatus.CREATED, {"ticket": ticket.to_dict()})
                    return

                parts = [p for p in path.split("/") if p]
                if len(parts) == 4 and parts[0] == "api" and parts[1] == "tickets":
                    ticket_id, action = parts[2], parts[3]
                    if action == "provide_input":
                        updated = hub.provide_input(
                            ticket_id,
                            actor_id=body["actor_id"],
                            reply=body["reply"],
                            approved=body.get("approved"),
                        )
                        self._send_json(HTTPStatus.OK, {"ticket": updated.to_dict()})
                        return
                    if action == "comment":
                        evt = hub.comment(
                            ticket_id,
                            actor_id=body["actor_id"],
                            text=body["text"],
                        )
                        self._send_json(HTTPStatus.OK, {"event": evt.to_dict()})
                        return
                    if action == "resolve":
                        updated = hub.resolve(
                            ticket_id,
                            actor_id=body["actor_id"],
                            summary=body.get("summary", "Resolved via Web UI"),
                        )
                        self._send_json(HTTPStatus.OK, {"ticket": updated.to_dict()})
                        return
                    if action == "request_changes":
                        updated = hub.request_changes(
                            ticket_id,
                            actor_id=body["actor_id"],
                            feedback=body.get("feedback", "Changes requested"),
                        )
                        self._send_json(HTTPStatus.OK, {"ticket": updated.to_dict()})
                        return
                    if action == "cancel":
                        updated = hub.cancel(
                            ticket_id,
                            actor_id=body["actor_id"],
                            reason=body.get("reason", "Cancelled via Web UI"),
                        )
                        self._send_json(HTTPStatus.OK, {"ticket": updated.to_dict()})
                        return
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Unknown endpoint"})
            except TicketError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            except KeyError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Missing field: {exc}"})
            except json.JSONDecodeError:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid JSON body"})

    return ThreadingHTTPServer((host, port), Handler)


def serve_ui(
    hub: TicketHub,
    *,
    host: str = "127.0.0.1",
    port: int = 8765,
    background: bool = False,
) -> tuple[ThreadingHTTPServer, str] | None:
    """Start the embedded Web UI server in blocking or background mode."""
    server = create_http_server(hub, host=host, port=port)
    actual_port = server.server_address[1]
    url = f"http://{host}:{actual_port}"
    if background:
        thread = threading.Thread(
            target=server.serve_forever, name="ticket-web-ui", daemon=True
        )
        thread.start()
        return server, url
    print(f"agent-ticket Web UI listening on {url} (Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return None
