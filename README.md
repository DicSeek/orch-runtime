# OrchRuntime

[![CI](https://github.com/DicSeek/orch-runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/DicSeek/orch-runtime/actions/workflows/ci.yml)

> **v0.1.0 早期预览版 / Experimental**：目前仅支持 **Windows 10/11**，面向**受信本地开发环境**。**Sol (Codex CLI)** 执行写任务，**Hydrogen (GemLatch)** 执行只读任务与异构二审。

> 面向 **Antigravity** 及任意 **MCP（Model Context Protocol）** 客户端的 **Rust 单二进制多 Agent 本地确定性编排运行时**。  
> 以 `orch.exe` + **SQLite (WAL)** + **git worktree** + **Win32 Job Object** 承担派单、DAG 调度、隔离执行、自动质量修复、异构二审、通道熔断与原子合并，让主大脑专注规划与拍板。

[![Rust](https://img.shields.io/badge/rust-2021-orange.svg)](https://www.rust-lang.org/)
[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](LICENSE)
[![Platform: Windows](https://img.shields.io/badge/platform-Windows-0078D6.svg)](#环境要求)

---

## 为什么要做 OrchRuntime？

在长周期 Coding 编排中，直接让宿主模型通过普通 MCP 工具同步调用编码 Agent 会遇到四个工程痛点：

1. **绕开 MCP 长阻塞超时墙**：多数 MCP 宿主对单次工具调用存在硬超时（例如 180 秒 `context deadline exceeded`）。OrchRuntime 的 `dispatch` / `dispatch_graph` 在 SQLite 事务提交后**秒级非阻塞返回任务 ID**，真正执行由后台调度器与子进程托管推进。
2. **0 Token 后台唤醒**：宿主拿到 ID 后，通过后台命令启动只读的 `orch wait <id>`（默认每 500ms 短事务轮询 SQLite）。等待期间主模型**零轮询、零 Token 消耗**，任务到达终态后进程退出并输出紧凑 JSON，由宿主的原生命令退出事件唤醒主大脑。
3. **规则代码化，不靠提示词自觉**：路径权限（`allowed_globs` / `forbidden_paths`）、测试与 `rustfmt` 机验、最多 2 次原会话质量打回、3+ 文件或净改动 >150 行或命中敏感路径的异构二审，全部由 Rust 状态机强制执行。
4. **隔离写码，不脏主工作区**：每个写任务都在独立 `git worktree` 与 `orch/<task_id>` 分支执行；合并通过 detached 集成 worktree 复验后，以 `git update-ref <ref> <new_oid> <old_oid>` CAS 原子前移未检出集成分支。

---

## 核心特性

- **MCP 8 工具与 CLI 零轮询唤醒**。`orch serve --stdio` 提供 8 个标准 MCP 工具。`orch run` 可直接派单并收集结果。普通 `orch wait` 和 `orch status` 只读查询 SQLite WAL。
- **DAG 拓扑调度与分支继承**：支持 `dispatch_graph` 依赖编排、`base_from` 代码分支继承、`review_of` 显式异构审阅节点，以及异常分支自动 `skipped` 传播。
- **产物 SHA-256 校验与读租约**：上游产出通过 `{{node_id.report_path}}` / `{{node_id.diff_path}}` 占位符注入下游只读路径，发布前校验 SHA-256 与字节长度，并维护读租约引用计数，防止过早清理 worktree。
- **Sol 最多 5 并发 + Glob 路径互斥**：按仓库将 `allowed_globs` 投影为路径前缀做静态互斥检查，支持 `serialize`（排队串行）与 `reject`（冲突拒单）策略。
- **自动质量打回与异构二审**：机验失败可附带失败证据沿用原 `session_id` 修复（上限 2 次）。Sol 写任务通过机验后，依据 `key_only | always | off` 策略触发 Hydrogen 只读二审。
- **SQLite 持久化熔断器与单半开探测**：按 `(channel, provider, model)` 持久化 `closed -> open -> half_open -> closed` 状态（402 断供冷却、429 `Retry-After` 限流冷却、连续 3 次瞬态故障冷却），半开期仅放行单次探测。
- **Win32 Job Object 进程树强回收**：每次子进程尝试绑定独立 Job Object（`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`），确保取消、超时或服务退出时子孙进程树与文件句柄完整回收，安全释放 worktree。
- **UTC 账本与幂等恢复**：所有变更型 MCP 工具强制 `request_id` 幂等。`ledger_report` 按 UTC 时间范围统计耗时、终态、失败分类和 Token 覆盖率。启动时对未完成尝试、终态事件与 Git 引用做对账恢复。

---

## 架构总览

```text
+----------------------- MCP Client (e.g. Antigravity) -----------------------+
|  Brain -> MCP: dispatch / dispatch_graph / task_collect / task_finalize     |
|        -> background shell: orch wait <t_id|g_id> --config orch.toml        |
|  Brain <- native command-exit event (0 tokens consumed while waiting)       |
+-----------|-----------------------------------------------------^-----------+
            | stdio (JSON-RPC 2.0)                                | exit code + compact JSON
            v                                                     |
+---------------------------------- orch.exe ---------------------+-----------+
|  serve -> SQLite control queue -> Scheduler -> Router                     |
|             |            |--> Sol (Codex CLI in isolated git worktree, <=5) |
|             |            \--> Hydrogen (GemLatch gateway/CLI, max_parallel=1)|
|             +--> Acceptance (diff scope, checks, SHA-256, 2nd review)       |
|             +--> Win32 Job Object (KILL_ON_JOB_CLOSE)                       |
|             +--> Git Finalize (detached integration + update-ref CAS)       |
|             +--> SQLite WAL + Artifact Store                                |
|                                    ^                                        |
|  run / wait / status --------------+ (queue, collect, observe)             |
+-----------------------------------------------------------------------------+
```

---

## 快速上手

### 环境要求

- **操作系统**：Windows 10 / 11（利用 Win32 Job Object 强回收子进程树）
- **工具链**：Rust（`edition = 2021`）、Git（支持 `git worktree` 与 `git update-ref`）
- **Worker（按需）**：
  - **Sol**：[Codex CLI](https://github.com/openai/codex)（`codex exec --json`）
  - **Hydrogen（可选）**：GemLatch 本地可执行文件或本地回环网关

### 1. 编译发布版二进制

```powershell
cargo build --release
```

编译产物位于 `target\release\orch.exe`。

### 2. 准备配置文件

复制示例配置为本地配置（`orch.toml` 已加入 `.gitignore`，不会被误提交）：

```powershell
Copy-Item orch.example.toml orch.toml
```

编辑 `orch.toml` 中的关键字段：
- `[workers.sol]`：配置 `provider`、`model`、`allowed_providers`、`allowed_models` 与 `credential_env`（环境变量名）。`reasoning_effort` 默认为 `high`。省略 `codex_bin` 时，Windows 会自动探测 `%APPDATA%\npm\codex.cmd` 与 `PATH`。
- `[workers.hydrogen]`：配置 `gateway_endpoint_env`（环境变量名）与可选 `gemlatch_bin`。仅运行 Sol 写任务时，可省略 `gemlatch_bin` 和实际网关环境变量，并将 `[runtime].second_review` 设为 `"off"` 跳过普通改动的自动二审。敏感路径、二进制变更或缺失的冻结差异统计仍需独立审阅。
- `[repos.<repo_id>]`：设置目标仓库 `root`、未检出集成分支 `target_ref`（如 `refs/heads/orch/integration`）、`forbidden_paths` 与验收命令 `[repos.<repo_id>.checks]`。

### 3. 准备未检出目标集成分支

`task_finalize` 的 `merge` 动作只允许更新**未在任何 worktree 检出**的本地分支引用。请在目标仓库中提前创建该分支：

```powershell
git -C C:\path\to\your-repo branch orch/integration HEAD
```

### 4. 接入 MCP 客户端

在 Antigravity 或任意支持 stdio MCP 的客户端配置中添加：

```json
{
  "mcpServers": {
    "orch-runtime": {
      "command": "C:\\path\\to\\orch-runtime\\target\\release\\orch.exe",
      "args": [
        "serve",
        "--config",
        "C:\\path\\to\\orch-runtime\\orch.toml",
        "--stdio"
      ],
      "env": {
        "ORCH_SOL_CREDENTIAL": "your-api-key-if-needed"
      }
    }
  }
}
```

---

## MCP 8 工具与 CLI 速查表

### MCP 工具（`orch serve --stdio`）

| 工具名 | 必填参数 | 可选参数 | 说明 |
| --- | --- | --- | --- |
| `dispatch` | `request_id`, `brief` | - | 校验并幂等入队单个任务简报，秒级返回 `task_id` |
| `dispatch_graph` | `schema_version`, `repo_id`, `request_id`, `nodes`, `result_node_ids` | `graph_deadline_s`, `auto_merge` | 原子校验无环 DAG 并入队，支持 `base_from` 与 `review_of` |
| `task_status` | `id` | `cursor` | 只读查询任务或图的紧凑状态快照与 `event_seq` |
| `task_collect` | `id` | `node_id` | 终态后收集 `<= 3000` 字节紧凑验收包、产物索引与 `decision_token` |
| `task_cancel` | `request_id`, `id` | `reason` | 通过 `CancellationToken` 与 CAS 状态转换取消活跃任务/图 |
| `task_finalize` | `request_id`, `id`, `action`, `decision_token`, `cleanup` | - | 依据 `decision_token` 执行 `merge` / `discard` 及 `retain` / `remove` 清理 |
| `channel_health` | - | `channel` | 探测 `hydrogen` / `sol` 可用性与熔断器状态 |
| `ledger_report` | `from_utc`, `to_utc` | `repo_id`, `channel`, `cursor` | 按 UTC 时间范围聚合执行统计、耗时与失败分类账本 |

### 版本与只读配置检查

```powershell
orch --version
orch check-config --config .\orch.toml
orch check-config --config .\orch.toml --check-ledger
orch check-reviewer --config .\orch.toml --port 3006
```

版本串包含包版本、源码指纹、目标平台和构建类型。默认的 `check-config` 离线检查配置，返回生效的默认二审策略和注册仓库数量。追加 `--check-ledger` 可只读核对现有数据库的配置归属。`check-reviewer` 只探测本机网关，可省略示例端口并使用已配置的环境变量。详见[验收分级、二审与预算说明](docs/runtime-quality.md)。

如需在调用前控制支出，可在私有配置中启用 `[runtime.budget]`。支持 Magpie 积分或美元，默认关闭。实际单次扣费可能超过预留额。启用前请核对[示例](orch.example.toml)中的计量来源和未知费用处理规则。

### CLI 派单与收集

```powershell
orch run --config orch.toml --brief-file brief.json --request-id <UUID> [--auto-merge-low-risk] [--repo-path <absolute>]
orch run --config orch.toml --graph-file graph.json --request-id <UUID> [--auto-merge-low-risk]
orch wait <t_id|g_id> --config orch.toml [--timeout <seconds>] [--collect]
orch status <t_id|g_id> --config orch.toml [--json]
orch scheduler --config orch.toml [--resident]
```

- `run` 提交 JSON 简报或 DAG 后立即刷新第一行 JSONL，内容只有 `task_id`（或 `graph_id`）和 `"status":"queued"`。结束时再写一行收据，诊断输出到 stderr。对同一数据库，CLI `run` 与 MCP `dispatch` 共用任务幂等键，CLI `run` 与 MCP `dispatch_graph` 共用 DAG 幂等键。UUID 统一为标准格式。CLI 文件或 MCP 简报内的 `request_id` 必须与外部 ID 一致。提交内容的指纹忽略这一顶层 ID，其他字段改变会返回 `idempotency_conflict`。旧版 `run`、`dispatch` 和 `dispatch_graph` 记录在原指纹可验证且结果唯一时返回原 ID。历史记录不一致或存在多个结果时返回 `idempotency_conflict`。
- `run`、`wait --collect` 和 `serve` 使用同一数据库的后台调度器与工作通道环境。数据库首次启动时绑定配置文件的规范路径和解析默认值、相对路径后的有效配置指纹。使用其他配置文件，或客户端与在线调度器的指纹不一致时，会在入队前返回 `configuration_mismatch`（CLI 退出码 `22`）。首次接管已有 Phase 1 数据库时先停掉旧进程，并使用与已登记仓库的 ID、根目录、目标引用和完整策略一致的配置启动。数据库已有登记记录时，首次接管要求登记集合完全匹配。
- 更新配置时，在原绑定路径编辑配置，等待现有调度器空闲退出，再用新配置重启客户端。下一任调度器在持有同一数据库的调度锁时，一次性写入新指纹和仓库登记。删除 `[repos.<repo_id>]` 后，新任务和 DAG 使用该 ID 提交会返回 `unknown_repo`。历史任务仍可收集、拍板和清理，按路径提交只会匹配当前登记。配置更新前未处理的旧指纹 MCP 控制请求会报 `configuration_mismatch`，可使用原业务 `request_id` 重试。
- `serve` 通过 SQLite 控制请求队列调用调度器。断开 stdio 或终止 `run` 进程后，后台调度器仍可继续工作。调度器在队列和进行中的工作清空后空闲约 5 秒退出。后台诊断写入数据库同目录的 `*.scheduler.log`。
- Windows 宿主 Job 若禁止进程脱离，且同一数据库尚无在线调度器，`run` 和 `serve` 会在入队前返回 `unsupported_host_job`（退出码 `22`）。请在该 Job 外用同一份配置启动 `orch scheduler --config orch.toml --resident`。`--resident` 会一直运行到 Ctrl+C；省略它时调度器在队列空闲五秒后退出。受限宿主可以使用已经在线的调度器。调度器退出后，下一次冷启动仍需在允许脱离的环境中执行。
- `wait --collect` 和 MCP `task_collect` 生成相同的紧凑 JSON。CLI 收据连同换行最多 3000 UTF-8 字节。`--collect` 将 `decision_token` 写入 SQLite。正在执行、等待自动合并结算或处于 `merging` 的任务或 DAG 返回 `not_ready`，`wait --collect` 会在需要时启动或复用调度器完成恢复后再返回收据。恢复继续处理未过期的排队任务，已被中断的执行进入 `infra_exhausted`（`runtime_interrupted`）。已结算的收据可直接读取。普通 `wait` 和 `status` 始终只读。`wait --timeout` 到期后可再次等待同一个 ID。
- DAG 合并先持久化 `cleanup=remove` 意图，再以 CAS 更新目标引用。恢复时若 CAS 已生效，收据返回原 `commit_sha`。工作树移除受租约和路径检查约束，暂时无法移除时返回 `cleanup_pending`，可在之后的调度器启动或再次请求清理时重试。清理保留产物。

| 退出码 | 含义 | 适用命令 |
| --- | --- | --- |
| `0` | `ready`（已通过机验与审阅，可收集拍板）或状态查询成功 | `run`, `wait`, `status` |
| `10` | `needs_brain`（目标不明确、权限或二审受阻、达到质量修复上限） | `run`, `wait` |
| `11` | `failed` / `skipped` | `run`, `wait` |
| `12` | `timed_out`（任务或图总期限耗尽） | `run`, `wait` |
| `13` | `canceled`（已取消） | `run`, `wait` |
| `14` | `infra_exhausted`（可用的执行通道或超时恢复机会已耗尽） | `run`, `wait` |
| `20` | `wait_timeout`（`--timeout` 本地观察超时，任务仍在后台运行） | `wait` |
| `21` | `not_found`（任务或图 ID 不存在） | `wait`, `status` |
| `22` | 运行时不可用，或 `run` 无法提交请求 | `run`, `wait`, `status` |

### 低风险自动合并与基线

- 简报可用 `"auto_merge":"low_risk"` 或 CLI 的 `--auto-merge-low-risk` 显式启用自动合并。自动合并适用于目标为 `refs/heads/orch/integration` 的独立写任务。至多修改两个文件，新增行和删除行之和不超过 150，且 `allowed_globs` 必须明确覆盖所有变更。重命名检查源和目标路径。安全、鉴权、沙箱、CI、公共 API 或协议路径以及二进制或无法核实统计的变更须人工拍板。
- 仓库至少配置一项检查。使用 `repo_id` 时，简报须选中仓库配置中的全部检查。候选和集成工作树的复验均须达到 A 级，含可核对的功能测试通过数。B、C 级保留人工决策，D 级验收失败。若触发二审，自动合并要求独立通道提供绑定冻结候选提交的 `pass` 审阅明确包含 `"blockers":[]`。集成引用必须未检出，并通过旧 OID 的 CAS。
- 成功的收据包含 `auto_merged: true`、实际 `commit_sha`、`diff_stat` 和清理状态。风险门槛或 CAS 阻止自动合并时，收据附上 `auto_merge_block_reason` 并保留任务 worktree。自动合并的 CAS 始终基于任务原始基线。收集待拍板的写任务时，`decision_token` 绑定目标引用的当前 OID。读取目标失败时收集返回错误。若目标再次变化，请重新收集、审阅并显式调用 `task_finalize`；合并会在批准的目标上复验并做 CAS。DAG 的自动合并请求以 `graph_auto_merge_unsupported` 返回，保留图级令牌以供 `task_finalize`。
- 在为写任务创建 worktree 前，若集成引用是仓库 `HEAD` 的严格祖先，运行时会对未检出的集成引用做 CAS 快进。收据中的 `baseline_status` 报告 `fast_forwarded`、`up_to_date`、`integration_ahead`、`diverged` 或其他基线结果。领先或分叉时从现有集成引用创建 worktree。DAG 的 `base_from` 节点继承父节点候选提交。

### 临时仓库

独立简报可用绝对 `repo_path` 或 `run --repo-path` 指定已有提交的 Git 工作树根目录。简报只可指定 `repo_id` 或 `repo_path` 其中之一。DAG 和 DAG 节点使用注册仓库 ID。

同一 Git 公共目录的目录别名和 linked worktree 共用路径互斥。匹配已注册仓库时应用注册策略及其中的全部检查。`repo_id` 仅接受注册仓库 ID，临时任务应使用 `repo_path`。临时仓库在 SQLite 保存原有的检查配置，新的有效 linked worktree 可更新同一身份的临时根目录，已有任务仍可通过该根目录收集和拍板。

首次临时写任务从 `HEAD` 创建稳定的 `refs/orch/adhoc/<hash>`。临时写任务必须通过 `git diff --check`，覆盖 worker 已提交的变更。检测到根目录的 `Cargo.toml` 时还运行 `cargo test`。临时写任务还按改动目录发现 Python、JavaScript、TypeScript 项目的[自动验收项](docs/runtime-quality.md)。`checks: []` 仍会运行这些默认检查。功能测试缺失时收据标记 `not_run`。使用 MCP `task_finalize` 和收据令牌可人工合并到临时引用并移除任务 worktree 和任务分支，合并结果保留在临时引用上。

临时只读任务使用独立 worktree。任务结算且 worker 已退出后，运行时自动清理该 worktree 和任务分支。收据与报告仍保存在 `artifact_root`。启动恢复会补做未完成的清理。请将 `artifact_root` 与任务 worktree 目录分开。

### 延迟清理

`cleanup: "remove"` 遇到读租约、文件占用或无法核实 worktree 时，已合并或丢弃的任务及 DAG 可保留 `cleanup_pending`。占用解除后，使用 `orch serve` 启动下一次调度器恢复，再收集最新的清理状态。若 Git 已移除 worktree 登记，重试会核对先前记录的目录身份。身份无法确认、遗留目录无法完整遍历或含链接和重解析点时，保留 `cleanup_pending`。状态未变的清理重试不会刷新旧任务的更新时间。重试仅处理已请求移除的任务 worktree 和任务分支，已更新的目标引用保持原样。

### Sol 执行与超时

- 单任务简报和 DAG 节点的 `TaskBrief.effort` 可设置为 `medium`、`high` 或 `xhigh`。省略时采用 `[workers.sol].reasoning_effort`。
- `[runtime].idle_timeout_s` 默认为 180 秒，读取到 stdout 或 stderr 后重新计时。`wall_timeout_s` 默认为 900 秒，是单次 Sol 执行的硬上限。任一上限触发时回收整个 Win32 Job。任务仍受独立的 `task_deadline_s` 约束，验收检查使用 `validator_timeout_s`。
- 旧版简报仍可通过 `attempt_timeout_s` 缩短 Sol 单次时限。Hydrogen 继续使用简报或 `[runtime]` 中的 `attempt_timeout_s`。
- Sol 触发单次硬超时后，若可确认原 Codex 会话，且任务期限尚有余量、熔断器允许执行，运行时在原 worktree 中续跑同一会话。`timeout_resume_limit` 默认为 1，设为 0 可禁用。续跑次数与质量修复次数分别计数。续跑前用尽剩余任务时限，或续跑再次超时（包括达到任务期限）时，任务进入 `infra_exhausted`。
- 写任务始终由 Sol 执行。执行通道超时耗尽、断开、限流、熔断或退出异常时，任务进入 `infra_exhausted`。独立的任务或图期限到期时进入 `timed_out`。

### 账本与终态事件

- `ledger_report.usage_coverage` 以 Sol 与 Hydrogen 的账本尝试为分母。它报告有任意用量的尝试数、四项 Token 计数均已知的尝试数，以及 `input_tokens`、`cached_input_tokens`、`output_tokens` 和 `reasoning_tokens` 各项的覆盖率与合计。旧账本行中缺失的字段保持未知。
- 每个终态任务在数据库同目录的 `events.jsonl` 中追加一行，包括 `task_id`、`repo_id`、`kind`、`worker`、`effort`、`duration_ms`、四项 `usage`、`outcome` 和 `checks`。取消或图超时会立即更新任务状态。仍有活动尝试时，事件等到账本提交后写出，以包含已知的用量和耗时。`duration_ms` 累计执行、验收和二审耗时。`timing_ms` 分列各阶段，排队和中断恢复等待单独计时。`attempt_metrics` 仅包含实际调用，`blocked_attempts` 和 `queue_timeouts` 单列。未知的 Token 数、执行通道和 effort 使用 `null`。启动时重放 SQLite 中尚待写入的事件，并按 `task_id` 去重。

---

## 安全设计

- **可配置模型与线路白名单**：`[workers.sol]` 必须通过 `allowed_providers` 与 `allowed_models` 双重校验（仅允许 `[A-Za-z0-9_.:/-]+`，长度 `1..=128`，且列表非空）。请求级 `TaskBrief` 启用 `#[serde(deny_unknown_fields)]`，严禁在派单时覆盖模型或线路。
- **路径安全与禁改红线**：所有变更均对照基线做完整 diff 范围审计（已提交、暂存、未暂存、未跟踪及意外忽略文件），统一拒绝路径逃逸、ADS、越界重解析点，且 `.git/**` 与 `repos.forbidden_paths` 强制优先于 `allowed_globs`。
- **凭证仅传环境变量名**：配置中 `credential_env` 与 `gateway_endpoint_env` 仅接受合法环境变量名，启动时拦截明文密钥或 URL；转录日志与错误摘要在落盘前执行脱敏与字节截断。
- **非交互零弹窗原则**：写任务默认 `interaction_policy = "no_prompt"`，绝不自动点击外部授权弹窗。权限阻塞通过 `needs_brain` 交回主大脑裁决。

---

## 项目结构与文档

```text
orch-runtime/
├── Cargo.toml
├── orch.example.toml              # 通用配置模板（复制为 orch.toml 使用）
├── LICENSE                        # GNU GPLv3 (GPL-3.0-only)
├── docs/
│   └── architecture-plan-v1.md    # 第一版完整架构设计文档
├── migrations/                    # SQLite schema 迁移脚本
├── src/
│   ├── main.rs / cli.rs           # serve / wait / status 入口
│   ├── config.rs                  # 严格配置解析与白名单校验
│   ├── domain/                    # 状态机、简报、回执与路径规则
│   ├── mcp/                       # MCP stdio JSON-RPC 2.0 服务与 8 工具
│   ├── scheduler/                 # DAG 调度、路径互斥锁、熔断器与超时管理
│   ├── executors/                 # Codex CLI (Sol) 与 GemLatch (Hydrogen) 适配
│   ├── acceptance/                # diff 范围审计、命令验收与异构二审
│   ├── artifacts/                 # SHA-256 产物发布、占位符解析与读租约
│   ├── git/                       # worktree 管理、CAS update-ref 合并与对账
│   ├── platform/                  # Win32 Job Object 与单实例互斥锁
│   └── store/                     # SQLite WAL 事务、恢复与账本查询
└── tests/                         # CLI、MCP、执行器与 Git 工作流的集成测试
```

- [架构设计文档 v1](docs/architecture-plan-v1.md)
- [配置模板](orch.example.toml)
- [GNU GPLv3 许可证（`GPL-3.0-only`）](LICENSE)

---

## 开发与测试

```powershell
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo test --all-targets --locked -- --include-ignored
cargo build --release --locked
```

## 已知限制（Known Limitations）

- **平台与成熟度**：v0.1.0 为实验性早期预览版，目前仅支持 Windows 10/11；进程树管理依赖 Win32 Job Object，尚不支持 Linux/macOS。
- **受信本地环境**：已注册仓库的验收命令默认继承宿主环境变量，新增的临时 Python 和前端检查默认使用基础环境变量白名单。可通过 `acceptance_env_allowlist` 配置白名单；执行仍以当前用户权限运行。worktree 与 Job Object 提供工作区隔离和进程生命周期管理，不构成运行不受信代码的安全沙箱。
- **大 diff 截断**：子进程 stdout/stderr 默认各最多保留 1 MiB。Git、验收和 worker 在检测到截断时会显式失败并记录完整性证据；需拆分任务或提高受控输出策略。
- **可选通道的边界**：只读任务和异构二审需要 Hydrogen。普通改动可降级为 Sol 同通道复审并交由人工拍板。高风险任务的独立审阅不可用时，运行时阻止进入 `ready`。
- **维护恢复**　停止实例后可运行 `orch maint --config <orch.toml> --cleanup-task <id>`，仅重试指定已收尾任务的待清理工作树。省略 `--cleanup-task` 会执行全局启动恢复、finalization 对账及受保护清理重试。
