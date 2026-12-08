# 多智能体与人机协作的工单 SDK

[English](README.md) · 简体中文

`agent-ticket` 是一个 Python SDK，用工单协调多个 Agent 和人的工作。每张工单记录任务目标、负责人、当前状态和交付物。Agent 可以把工作拆成子工单，也可以向指定的人提问或请求审批。子工单结束或收到回复后，负责的 Agent 可以继续处理。

例如，人提交一项配置变更，协调 Agent 把修改和验收分别交给两个 Agent。修改前需要批准时，审批人可以在 Web 看板查看问题并回复。整个过程中，参与者都能从工单看到当前轮到谁、做过哪些决定，以及最终交付了什么。

## 快速开始

需要 Python 3.10 或更高版本，运行时仅使用标准库。在仓库根目录运行以下命令，体验拆单、人工审批和验收流程。示例使用同步 Python 函数模拟 Agent，无需模型密钥。

```bash
python3 examples/01_human_agent_loop.py --web
```

打开终端显示的本地地址，在等待输入的子工单中提交审批，即可查看后续的验收结果。省略 `--web` 可在终端完成审批。

## 接入自己的 Agent

用 `@hub.agent` 注册同步处理函数。下面的示例中，Agent 请求发布说明的标题，收到回复后生成 Markdown 文件作为工单交付物。

```python
from agent_ticket import TicketContext, TicketHub

hub = TicketHub()
hub.register_human("editor", "编辑")

@hub.agent("writer", "写作 Agent")
def write_notes(ctx: TicketContext) -> None:
    answer = ctx.last_input
    if answer is None:
        ctx.request_input("本次发布说明的标题是什么？", target_id="editor")
        return
    ctx.add_artifact("release-notes.md", f"# {answer['reply']}\n")
    ctx.resolve("已生成发布说明初稿")

try:
    ticket = hub.create_ticket(
        "准备发布说明", "生成一份带标题的初稿", created_by="editor", assignee="writer"
    )
    hub.wait_until_idle()
    waiting = hub.list_inbox("editor")[0]
    hub.provide_input(
        waiting.id, actor_id="editor", reply="十二月更新", expected_version=waiting.version
    )
    hub.wait_until_idle()
    print(hub.list_artifacts(ticket.id)[0].content)  # 输出：# 十二月更新
finally:
    hub.close()
```

每次唤醒都会从处理函数入口重新执行。可以像示例一样读取最近的回复，也可以检查子工单、事件和已有交付物来决定下一步。需要调用模型或执行外部操作时，由处理函数接入，并处理重复执行的情况。

## 持久化与调度

`TicketHub()` 默认使用内存 SQLite。传入 `TicketHub(db_path="tickets.db")` 后，工单、事件和交付物会写入文件。使用同一文件的 CLI 可以查看待办和工单详情，也可以提交回复。

```bash
python3 -m agent_ticket --db tickets.db inbox editor
```

调度队列属于当前 Hub 进程。通过已注册 Agent 的 Hub 或它启动的 Web 看板回复，工单会自动续办。独立 CLI 提交的回复会写入数据库，应用需自行通知执行进程继续处理。重启后也需要重新注册 Agent 并调度待办。

可用 `max_depth` 限制子工单层级，用 `max_hops` 限制转单次数。工单设置 TTL 后，由应用调用 `check_expired_tickets()` 检查超时并触发升级。

## 从 0.1 升级到 0.2

回复时须携带用户看到问题时的工单版本。Python 和 HTTP 接口使用 `expected_version`，CLI 使用 `--expected-version`。重试时沿用原版本和原回复：同一参与者重复提交已接受的回复，只会记录一次。遇到版本冲突时，请重新展示工单供用户确认。SDK 抛出 `ConcurrencyError`，HTTP 返回 409。已有 SQLite 工单库可继续使用。

## 许可证

本项目采用 [MIT 许可证](LICENSE)。
