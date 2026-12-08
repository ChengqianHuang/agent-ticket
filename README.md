# agent-ticket：以工单为原语的人机 / 多智能体协作 SDK

`agent-ticket` 是一个**零外部依赖、开箱即用**的 Python SDK 基础版，用于实践「**人 ↔ Agent、Agent ↔ Agent 协作的最佳抽象是工单系统**」这一理念。

相比纯聊天（Chat）或一次性 RPC，工单模型把**异步任务状态机、人机审批边界（HITL）、父子任务拆解、结构化交付物（Artifacts）、审计日志与防失控护栏**统一到同一套对称接口上。

## 核心特点

- **零配置本地运行**：核心仅依赖 Python >= 3.10 标准库，默认采用单文件 SQLite 持久化 + 进程内单飞（single-flight）线程池调度，无需 Redis / Postgres / Docker。
- **人机对称（Symmetry）**：`Human` 与 `Agent` 同为 `Participant`，共用 `create_ticket`、`spawn_subticket`、`assign`、`comment`、`request_input`、`provide_input`、`add_artifact`、`resolve` 等 API。
- **自带人类入口**：内置零构建单页 Web 看板（`hub.serve_ui()`）与终端 CLI（`python3 -m agent_ticket`），无需手写前端即可完成工单查看与审批恢复。
- **原生防失控护栏**：
  - 状态机合法流转约束（`OPEN` / `IN_PROGRESS` / `WAITING_INPUT` / `IN_REVIEW` / `DONE` / `FAILED` / `CANCELLED`）；
  - 子工单最大深度限制（`max_depth`）；
  - 转单最大跳数限制（`max_hops`，超限自动升级转人工）；
  - TTL 超时升级（`check_expired_tickets()`）；
  - 基于 `version` 字段的 SQLite 乐观锁，防止并发覆盖。

## 目录结构

| 路径 | 职责 |
|---|---|
| `agent_ticket/models.py` | 领域模型、状态机流转表、异常定义 |
| `agent_ticket/store.py` | `TicketStore` 协议抽象与 `SQLiteTicketStore` 实现 |
| `agent_ticket/runtime.py` | 按工单单飞（single-flight）的本地线程调度器 |
| `agent_ticket/hub.py` | `TicketHub` 核心引擎、`@hub.agent` 装饰器、`TicketContext` 与护栏 |
| `agent_ticket/web_ui.py` | 嵌入式 Web 看板与 REST JSON API |
| `agent_ticket/cli.py` | 命令行 Inbox / 详情查看 / 审批回复 / 启动 UI 工具 |
| `examples/01_human_agent_loop.py` | 完整闭环 Demo：人提单 → Triage 拆单 → Coder 高危挂起等人审批 → Reviewer 验收 |
| `examples/02_guardrails_demo.py` | 护栏演示：子单深度、转单死循环升级、TTL 超时、乐观锁冲突 |
| `tests/test_ticket_sdk.py` | `unittest` 自动化测试套件 |

## 5 分钟快速上手

无需安装第三方库，直接在 `4. 概念实践/ticket-sdk` 目录下即可运行：

```bash
cd "4. 概念实践/ticket-sdk"

# 1. 运行主闭环（终端交互式人工审批）
python3 examples/01_human_agent_loop.py

# 2. 用内置 Web 看板审批（启动后打开 http://127.0.0.1:8765）
python3 examples/01_human_agent_loop.py --web

# 3. 演示护栏机制（深度限制、转单升级、TTL、乐观锁）
python3 examples/02_guardrails_demo.py

# 4. 运行单元测试
python3 -m unittest discover -s tests -v
```

如果希望作为可编辑包安装到当前 Python 环境：

```bash
python3 -m pip install -e . --no-build-isolation
```

## 跨进程持久化与 CLI 调试

把 `--db` 指向磁盘 SQLite 文件后，工单状态与讨论流可跨进程恢复，并可通过 CLI 查看和介入：

```bash
python3 -m agent_ticket --db ./tickets.db list
python3 -m agent_ticket --db ./tickets.db inbox alice
python3 -m agent_ticket --db ./tickets.db show <ticket_id>
python3 -m agent_ticket --db ./tickets.db reply <ticket_id> --by alice --approve --reply "同意执行"
python3 -m agent_ticket --db ./tickets.db ui --port 8765
```

## 最小代码片段

```python
from agent_ticket import TERMINAL_STATUSES, TicketContext, TicketHub

hub = TicketHub()
hub.register_human("alice", "Alice")

@hub.agent("assistant", "Assistant Agent")
def handle(ctx: TicketContext) -> None:
    if ctx.last_input is None:
        ctx.request_input("请确认是否继续部署？", target_id="alice")
        return
    if ctx.last_input.get("approved"):
        ctx.add_artifact("deploy.log", "deploy succeeded")
        ctx.resolve("部署完成")
    else:
        ctx.fail("人工取消部署")

ticket = hub.create_ticket("发布新版本", "部署 v1.2", created_by="alice", assignee="assistant")
hub.wait_until_idle()
hub.provide_input(ticket.id, actor_id="alice", reply="批准", approved=True)
final = hub.wait_for_ticket(ticket.id, statuses=TERMINAL_STATUSES)
print(final.status.value, final.result_summary)
```

## 基础版边界与后续演进方向

当前为基础概念实践版，故意保持克制：
- **模型无关**：Demo 使用确定性规则模拟 Agent；实际使用时只需在 `@hub.agent` 处理函数内调用 OpenAI / Gemini / LangGraph，并通过 `ctx` 回写工单即可。
- **存储可扩展**：目前默认实现 `SQLiteTicketStore`，后续实现 `TicketStore` 协议即可平滑替换为 PostgreSQL / Redis。
- **协议桥接位**：后续可在本 SDK 之上暴露 MCP Server 工具集（让任意外部 Agent 直接接单/提单），或将远程 A2A Agent 包装为虚拟 `Participant` 接入工单流。
