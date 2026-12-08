"""End-to-end demo: Human -> Triage Agent -> Coder Agent -> Human Approval -> Reviewer Agent.

Run modes:
  python3 examples/01_human_agent_loop.py                # Interactive terminal approval
  python3 examples/01_human_agent_loop.py --web          # Embedded Web Kanban UI approval
  python3 examples/01_human_agent_loop.py --auto-approve # Non-interactive quick check
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from agent_ticket import TERMINAL_STATUSES, TicketContext, TicketHub, TicketStatus


def build_demo_hub(db_path: str) -> TicketHub:
    hub = TicketHub(db_path=db_path)
    hub.register_human("alice", "Alice (Tech Lead)", skills=["approval", "ops"])

    @hub.agent("triage", "Triage Agent", skills=["planning", "routing"])
    def triage_agent(ctx: TicketContext) -> None:
        children = {c.title: c for c in ctx.children}

        failed = [c for c in children.values() if c.status == TicketStatus.FAILED]
        if failed:
            ctx.fail(f"Sub-ticket {failed[0].id} failed: {failed[0].result_summary}")
            return

        patch_title = "生成限流配置补丁"
        review_title = "验收补丁与回归检查"

        if patch_title not in children:
            ctx.comment("收到主工单，已拆分子任务指派给 coder。")
            ctx.spawn(
                title=patch_title,
                goal="将生产环境网关限流阈值从 100 QPS 调整为 500 QPS 并生成变更补丁",
                assignee="coder",
                context={"service": "api-gateway", "from_qps": 100, "to_qps": 500},
            )
            return

        patch_ticket = children[patch_title]
        if patch_ticket.status != TicketStatus.DONE:
            return

        if review_title not in children:
            ctx.comment(f"编码子单 {patch_ticket.id} 已完成，派发验收子单给 reviewer。")
            ctx.spawn(
                title=review_title,
                goal="检查限流配置补丁的合法性并输出验收报告",
                assignee="reviewer",
                context={"patch_ticket_id": patch_ticket.id},
            )
            return

        review_ticket = children[review_title]
        if review_ticket.status == TicketStatus.DONE:
            ctx.add_artifact(
                "release_summary.md",
                (
                    "# 变更交付摘要\n\n"
                    f"- 编码子单: `{patch_ticket.id}` ({patch_ticket.result_summary})\n"
                    f"- 验收子单: `{review_ticket.id}` ({review_ticket.result_summary})\n"
                ),
            )
            ctx.resolve("所有子工单已通过人工审批与自动化验收，主工单关闭。")

    @hub.agent("coder", "Coder Agent", skills=["config", "python"])
    def coder_agent(ctx: TicketContext) -> None:
        last_input = ctx.last_input
        if last_input is None:
            ctx.comment("检测到涉及生产环境网关限流阈值变更，触发人工审批门禁。")
            ctx.request_input(
                "高危操作审批：是否批准将 api-gateway 生产限流从 100 QPS 调整为 500 QPS？",
                target_id="alice",
                metadata={"risk_level": "high", "target": "api-gateway"},
            )
            return

        if last_input.get("approved") is False:
            ctx.fail(f"人工审批未通过：{last_input.get('reply')}")
            return

        ctx.add_artifact(
            "rate_limit.patch",
            "--- a/gateway.yaml\n+++ b/gateway.yaml\n-  max_qps: 100\n+  max_qps: 500\n",
            mime_type="text/plain",
        )
        ctx.resolve(f"已依据审批意见 ({last_input.get('reply')}) 生成限流补丁")

    @hub.agent("reviewer", "Reviewer Agent", skills=["qa", "review"])
    def reviewer_agent(ctx: TicketContext) -> None:
        ctx.add_artifact(
            "review_report.md",
            "## 验收结论: PASS\n\n- 语法检查: 通过\n- 阈值区间检查 (<= 1000 QPS): 通过\n",
        )
        ctx.resolve("补丁检查通过，准予发布")

    return hub


def main() -> None:
    parser = argparse.ArgumentParser(description="Run human-agent ticket collaboration demo")
    parser.add_argument("--db", default=":memory:", help="SQLite DB path (default: :memory:)")
    parser.add_argument("--web", action="store_true", help="Open Web Kanban UI for approval")
    parser.add_argument("--port", type=int, default=8765, help="Web UI port (default: 8765)")
    parser.add_argument(
        "--auto-approve",
        action="store_true",
        help="Automatically approve human prompt without waiting for input",
    )
    args = parser.parse_args()

    hub = build_demo_hub(args.db)
    server_info = None
    try:
        if args.web:
            server_info = hub.serve_ui(port=args.port, background=True)
            _, url = server_info
            print(f"[Web UI] 已启动看板: {url}")

        root = hub.create_ticket(
            title="修复线上限流配置告警并上线",
            goal="排查 api-gateway 限流告警，完成配置升级并通过验收",
            created_by="alice",
            assignee="triage",
        )
        print(f"[Main] Alice 创建主工单 {root.id} -> 指派给 triage")

        if args.web:
            print("[Web UI] 请在浏览器打开看板，查看『Waiting Input』列并点击批准/驳回...")
            final = hub.wait_for_ticket(root.id, statuses=TERMINAL_STATUSES, timeout=300.0)
        else:
            hub.wait_until_idle(timeout=5.0)
            inbox = hub.list_inbox("alice")
            for waiting in inbox:
                if waiting.status == TicketStatus.WAITING_INPUT:
                    print(f"\n[Inbox -> alice] 工单 {waiting.id} ({waiting.title}) 等待输入:")
                    print(f"  Prompt: {waiting.pending_prompt}")
                    if args.auto_approve:
                        approved, reply = True, "LGTM, approved automatically"
                    else:
                        ans = input("  是否批准? [y/n]: ").strip().lower()
                        approved = ans in ("y", "yes", "")
                        reply = input("  附言 (回车使用默认): ").strip() or (
                            "同意升级至 500 QPS" if approved else "暂缓变更"
                        )
                    hub.provide_input(
                        waiting.id, actor_id="alice", reply=reply, approved=approved
                    )
            final = hub.wait_for_ticket(root.id, statuses=TERMINAL_STATUSES, timeout=5.0)

        hub.wait_until_idle(timeout=5.0)
        assert final is not None
        print(f"\n[Done] 主工单 {final.id} 最终状态: {final.status.value}")
        print(f"  摘要: {final.result_summary}")
        print("\n[工单树]")
        print(f"  - {final.id} [{final.status.value}] {final.title}")
        for child in hub.list_tickets(parent_id=final.id):
            print(f"    └─ {child.id} [{child.status.value}] ({child.assignee}) {child.title}")
            for art in hub.list_artifacts(child.id):
                print(f"       [Artifact] {art.name} ({art.mime_type})")
    finally:
        if server_info is not None:
            server, _ = server_info
            server.shutdown()
            server.server_close()
        hub.close()


if __name__ == "__main__":
    main()
