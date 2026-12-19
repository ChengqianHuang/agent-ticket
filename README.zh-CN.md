# agent-ticket — 面向多智能体与人机协作的嵌入式工单 SDK

[English](README.md) · 简体中文

一张工单跟踪一个业务目标。即使工作经过多个 Agent 转交、人工审批和多轮返工，也能查到下一步由谁处理、当前审核哪一版、最终验收了哪个交付物。启用 SQLite 持久化调度后，处理进程可以在提问后退出，重启后从已提交的决定继续执行。

核心包只依赖 Python 标准库，无需模型密钥或独立服务。短流程可以使用内存模式，单机多进程协作可以共享本地 SQLite 文件。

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

### 一轮执行何时结束

`TicketContext` 的写入权限绑定到本轮开始时的负责人和工单版本。转派、请求输入、提交审核、完成或标记失败后，处理函数应立即返回。函数返回后，旧上下文仍可读取最新工单。继续写入会抛出 `ConcurrencyError`，即使工单后来又转回同一个 Agent。

内置 SQLite 存储在写入评论、创建子单和保存交付物的事务中核对执行权限。自定义存储需要实现 [TicketStore](agent_ticket/store.py) 中的可选契约 `supports_turn_checks` 才能提供同等保证。旧存储对这三类操作只做写入前检查。

## 持久化与调度

`TicketHub()` 默认使用内存 SQLite。传入 `TicketHub(db_path="tickets.db")` 后，工单、事件和交付物会写入文件。使用同一文件的 CLI 可以查看待办和工单详情，也可以提交回复。

```bash
python3 -m agent_ticket --db tickets.db inbox editor
```

默认使用进程内调度。独立 CLI 提交回复会更新工单，应用需自行通知执行进程继续处理。

### SQLite 持久化调度

首次启用可用 `TicketHub(db_path="tickets.db", durable=True)`，也可以在 CLI 子命令前加 `--durable`。设置会保存在数据库文件中，以后打开同一文件的新版 Hub 和 CLI 省略该选项即可。显式传入 `durable=False` 会抛出 `SchemaError`。如果自行传入存储实例，请在构造 `SQLiteTicketStore(path, durable=True)` 时启用。

进程重启后，先注册处理函数，再执行待办。下面复用上文的 `write_notes` 函数。

```python
from agent_ticket import TicketHub

worker = TicketHub(db_path="tickets.db", durable=True, auto_dispatch=False)
try:
    worker.register_agent("writer", "Writer", handler=write_notes)
    while worker.run_pending():
        pass
finally:
    worker.close()
```

每次 `run_pending()` 同步处理调用时已就绪的一批任务，返回启动的执行轮数。`process_ticket(id)` 只消费指定工单的一轮待办。没有对应处理函数的任务会留在队列中。外部进程写入后，需要应用再次调用扫描。自动调度只响应本地写入，`wait_until_idle()` 只等待本地线程池空闲。

- 创建、认领、转派、接受回复、指定审核人、要求修改和符合条件的子单完成，都会在写入事件的同一事务中安排执行。只有分配给 Agent 且可执行的工单才会入队。未指定审核人时，由调用方决定后续路由。
- 用 `hub.list_executions(ticket_id)` 查看触发事件和执行状态。尚未开始的多次唤醒会合并，保留首次触发事件。开始时用 `ctx.execution.through_seq` 固定本轮输入的事件序号上限，成功后将其记录为 `processed_seq`。执行期间的新唤醒留给下一轮。通过上下文写入的事件和交付物记录 `ctx.execution_id`。
- 处理函数正常返回即确认本轮结束。父单创建子单后可以直接返回，等子单完成再继续。转派、提问或提交审核会在状态变更事务内结束本轮，处理函数应立即返回。当前轮未捕获的普通业务异常会使执行和工单失败。外部撤销或转派会使旧轮次失效，旧处理函数后续抛出的异常不会撤销已提交的交接。

**升级与恢复边界**。升级前请停用旧版写入进程并备份 SQLite 文件。新版首次打开时会在事务中升级 0.2 的无版本库，本地调度模式也会执行迁移。旧工单不会被自动重跑。如需明确恢复某张工单，调用 `hub.resume_ticket(ticket.id, actor_id="editor", expected_version=ticket.version)`。生产进程退出后，已提交的待办仍可消费。升级前没有租约且处于执行中的记录会标记为失败，恢复前需核对外部操作结果。

### 故障恢复、审核与权限

- 定期调用 `run_pending()`，处理外部写入、到期租约和延迟重试。执行者自动续约，默认租期 30 秒。每次接管都会递增执行代次，旧执行者无法继续通过上下文写入。临时失败可抛出 `RetryableError`，默认共尝试 3 次，重试间隔 1 秒。用 `hub.list_attempts(execution.id)` 查看每次结果。请在处理函数外调用 `close()`，停止新领取并等待活动任务结束。
- `ctx.spawn`、`ctx.comment`、`ctx.add_artifact` 可指定稳定的 `key`。同一工单内相同键和参数返回首次结果，参数不同抛出 `IdempotencyConflict`。持久化模式省略键时按本轮执行 ID 和调用顺序去重，存在分支时请显式指定键。调用外部系统可传入 `ctx.effect_key(name)`，下游需支持去重。结果不明时先查账或请求人工确认。
- `ctx.submit_review(summary, reviewer_id=..., artifact_id=...)` 绑定交付物版本。退回修改默认交给提交人，审核期间提问会在回复后恢复审核。验收和退回带交付物的工单需要提交所见版本，验收结果记录在 `accepted_artifact_id`。同名交付物有新版时，旧版审批会被拒绝。
- `ctx.wait_for_children(*ids)` 在子单尚未全部结束时返回 `None`，此时处理函数应直接返回。子单结束后再次执行，调用方根据每张子单的结果决定是否接受部分失败。父子单之间不会自动传播失败或取消。
- 可通过 `TicketHub(policy=...)` 注入操作权限检查。宿主负责身份认证，每个进程需独立配置策略。独立 CLI 和内置看板只适合可信本机使用。用 `hub.list_events(ticket_id, after_seq=last_seen, limit=100)` 分页读取历史。

详见[运行与升级指南](docs/reliability.md)和 [SQLite 测试记录](benchmarks/README.md)。

### 强制审批与验收

提交时调用 `ctx.submit_review("Ready", reviewer_id="reviewer", artifact_id=patch.id, approver_id="owner")`。审核人通过 `ctx.request_input("是否验收当前版本？", target_id="owner")` 发起审批。恢复审核后读取 `ctx.ticket.approval_granted`，拒绝时用 `ctx.request_changes(...)` 退回修改。指定审核人后，只有当前审核人可以退回或验收。审批通过后仍需调用 `resolve` 才会结单。

**兼容性变化**。显式回复 `approved=False` 会阻止成功结单，同样适用于旧调用方式和审核之外的提问。转派、重启或普通文字回复都不会解除限制。可以重新向同一审批人提问，由其明确改为批准。绑定审批人后，每轮重新提交都需要重新批准。旧库首次打开会升级到 schema 5，请先备份，详见[审批规则与升级说明](docs/reliability.md#approval-and-acceptance)。

### 下一版本的命令约束

- 工单进入 `done`、`failed` 或 `cancelled` 后，再次变更状态会抛出 `InvalidTransitionError`。重复结单不会修改版本、摘要或父单历史。
- 状态变更命令中，只有 `assign` 可以保持原状态。处理、审核、等待输入期间都能转派，每次计入转派次数。等待期间转派会保留问题和答复人，答复前需刷新版本。收到回复后，新负责人才能继续处理。等待期间转派超限会抛出 `GuardrailError`。
- `provide_input` 要求回复为字符串。可选的 `approved` 仅接受布尔值或 `None`，传入整数或 `"false"` 等字符串会抛出 `TicketValidationError`（HTTP 400）。同一答复人用原版本重试相同的回复和审批决定，只返回最新工单，结单后也不会重复写事件或触发调度。
- 新建工单、事件和交付物的 ID 保留前缀，后接完整的 32 位 UUIDv4 十六进制字符串。旧短 ID 仍然可用，调用方应将 ID 整体保存和传递。

### 护栏和超时处理

`max_depth`、`max_hops` 和 `ttl_seconds` 只接受非负整数。子工单可以继承或收紧父单的层级上限和转派上限。根工单深度为零，每张工单独立计算转派次数。

应用调用 `check_expired_tickets()` 将超时工单升级给已注册的人类参与者。TTL 为零时立即到期。检查会跳过等待输入和已结束的工单。接受回复时，已过期的 `expires_at` 会清空，尚未到期的期限保持不变，原始 `ttl_seconds` 保留。

检查成功时返回已升级的工单列表。如果升级目标缺失、目标是 Agent，或工单处于审核中，检查会继续处理其他工单，最后抛出 `EscalationError`。可从 `.failures` 按工单 ID 查询失败原因，从 `.escalated` 获取已成功升级的工单。并发版本冲突会跳过，下一次检查时重新判断。

### 子工单结束时的事务保证

使用 SQLite 时，`resolve`、`fail` 和 `cancel` 会在同一事务中保存工单结果、状态事件和符合条件的父单通知。等待输入的父单会收到事件并保留原问题。父单已结束或子单设置了 `wake_parent_on_done=False` 时，系统会跳过通知。提交后的本地调度仍依赖正在运行的 Hub。

使用自定义存储时，可通过 `TicketHub(store=store, require_atomic_completion=True)` 在启动时拒绝缺少 [AtomicCompletionStore](agent_ticket/store.py) 扩展的实现。默认兼容旧存储，旧存储仍分两次写入。实现新后端时，可将 [CompletionContract](tests/test_completion_contract.py) 与 `unittest.TestCase` 组合，提供空存储和一个能注入并检查父单事件写入失败的上下文管理器。

## 从 0.1 升级到 0.2

回复时须携带用户看到问题时的工单版本。Python 和 HTTP 接口使用 `expected_version`，CLI 使用 `--expected-version`。重试时沿用原版本和原回复：同一参与者重复提交已接受的回复，只会记录一次。遇到版本冲突时，请重新展示工单供用户确认。SDK 抛出 `ConcurrencyError`，HTTP 返回 409。已有 SQLite 工单库可继续使用。

## 许可证

本项目采用 [MIT 许可证](LICENSE)。
