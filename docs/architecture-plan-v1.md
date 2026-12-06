# OrchRuntime 第一版项目规划

版本 v1.1 · 2026-12-05 · 第一版架构规划（正式项目名：OrchRuntime）

## 1. 项目定位、硬约束与系统边界

OrchRuntime 是 Antigravity 下的三合一本地编排运行时。Antigravity 内的 Gemini 4 Neon 负责提出目标、约定改动边界、解读验收证据和拍板合并。OrchRuntime 用 **Rust 单二进制 + SQLite + git worktree** 承担派单、排队、路由、超时、重试、降级、机器验收和记账。Neon 只走宿主提供的交互及本地工具，无外部 API。

| 角色 | 执行边界 | 并发与交互 |
| --- | --- | --- |
| 大脑 Neon | 用 MCP 派单和收证据，通过 Antigravity 等待任务事件，显式发出 finalize | 等待期不发起模型轮询 |
| 工人 A Hydrogen | Gemini 4 Hydrogen 网页端，经本机 GemLatch v0.5.1 执行 | 全局单通道。Developer Mode 只读 0 弹窗，写文件需要 Allow |
| 工人 B Sol | GPT-6.2 Sol，经本机 Codex CLI 子进程在独立 git worktree 执行 | 非交互 0 弹窗。M2 默认最多 5 个并行执行槽 |
| 运行时 | 固定规则验收工作树和产物，生成证据，依据 Neon 指令更新受控 Git 引用 | Windows 单机、本地存储、单状态写入者 |

本机基线采用已核实的 Windows、`rustc 1.100.0`、`cargo 1.100.0` 和 `git 2.54.0.windows.1`。实施时由项目维护者指定一个现有 Git 仓库作为试点，登记仓库根、可合并引用、禁改规则和验收配置。工作树、状态库和产物使用运行时受控目录。机密读取规则覆盖派单上下文、工作器可见路径、日志和产物导出，凭据由原有本机集成管理。

## 2. 总体架构与零 Token 唤醒机制

```text
+-------------------- Antigravity ---------------------+
| Neon -> MCP dispatch/collect/finalize                |
|      -> background run_command: orch wait <id>       |
| Neon <- native command-exit event                    |
+-----------|--------------------------------^---------+
            | stdio                          | exit + compact JSON
            v                                |
+----------------------- orch.exe -----------|---------+
| serve -> Scheduler -> Router -> A: GemLatch -> H web |
|               |           \--> B: Codex CLI -> Sol  |
|               +--> Checks / git worktree / Finalize  |
|               +--> SQLite WAL + artifact store      |
|                              ^                       |
| wait / status ---------------+ read-only             |
+------------------------------------------------------+
```

1. `orch serve --stdio` 提供本地 MCP Server。实测 Antigravity 单次 MCP 工具调用在 3 分钟（180s）处存在硬超时截断（`context deadline exceeded`），同步 MCP 跑长 Coding 任务天生会撞墙。因此 `dispatch` 和 `dispatch_graph` 在 SQLite 事务提交后秒级非阻塞返回 ID，执行由后台调度器 + Rust 子进程托管推进。MCP stdout 专用于协议，诊断走 stderr 或本地受限日志。
2. Neon 拿到 ID 后，用 Antigravity 后台 `run_command` 启动 `orch wait <task_id|graph_id>`。CLI 通过同一配置读取本地库，按 `event_seq` 短事务观察状态，默认每 500 ms 检查一次，等待时保持静默。每次本地检查只消耗机器资源，等待阶段 Neon 的模型调用和 Token 消耗均为 0。
3. 执行态变成终态后，`orch wait` 输出一条紧凑 JSON 并退出。Antigravity 的原生命令退出事件唤醒 Neon。Neon 用一次 `task_collect` 收取证据，决定 `task_finalize` 或补充工作。`task_status` 和 `orch status` 用于按需查看与故障定位，禁止将 Neon 循环轮询 `task_status` 作为常规流程。
4. M1 首日实测后台命令能否跨足默认任务期限、成功和非零退出均能否唤醒原会话，以及挂起期间是否新增模型调用。宿主绑定的 MCP 服务须在挂起期间存活。CLI 用 SQLite 心跳识别服务停机，输出 `runtime_unavailable` 供恢复后重新挂等。若本机宿主无法可靠投递事件，M1 的自动唤醒项阻塞，保留人工按需 `orch status`。

## 3. 核心接口契约（MCP 8 工具 + CLI）

MCP 方法使用 `schema_version: 1`。任务、图分别用 `t_`、`g_` 前缀，`id` 参数同时支持二者。状态返回 `execution_state`、`finalize_state`、`event_seq` 和适用的 `reason_code`。变更工具必带 `request_id`，同键同载荷重放原回执，同键异载荷返回 `idempotency_conflict`。工具参数错误、任务失败和 Git 处置失败分别用稳定错误码或状态表达。图聚合支持有界节点摘要和游标，初次派单回执只回标识、状态及等待提示。

| 工具 | 关键入参 | 结果及约束 | 阶段 |
| --- | --- | --- | --- |
| `dispatch` | `request_id`, `brief` | 持久化简报、解析仓库和基线，返回 `task_id` | M1 |
| `dispatch_graph` | `request_id`, `nodes`, `result_node_ids`, `graph_deadline_s` | 原子验证并入队，返回 `graph_id` 和节点到任务映射。节点包含简报、依赖和可选 `base_from`、`review_of` | M2 |
| `task_status` | `id`, 可选 `cursor` | 只读快照，含队列阻塞、当前阶段、期限及最近事件序号 | M1 |
| `task_collect` | `id`, 可选 `node_id` | 返回当前紧凑验收包和产物索引，运行中返回 `not_ready`。图默认返回聚合包，可按节点取证 | M1 |
| `task_cancel` | `request_id`, `id`, 可选 `reason` | 登记取消并停止执行器，按有界确认时间落终态。取消图会停止所有未终态节点 | M1 |
| `task_finalize` | `request_id`, `id`, `action`, `decision_token`, `cleanup` | `action = merge \| discard`，`cleanup = retain \| remove`。响应处置结果、目标提交和清理状态 | M1 |
| `channel_health` | 可选 `channel` | 只读返回可用性、占用、最近失败类和熔断状态。M1 提供基础健康，M2 增加持久化冷却信息 | M1 |
| `ledger_report` | `from_utc`, `to_utc`, 可选 `repo_id`, `channel`, `cursor` | 返回有界聚合计数、耗时、用量及失败分类，支持按游标查账 | M2 |

**统一简报示例**。相同 `brief` 用于单任务和 DAG 节点。`checks` 引用仓库管理员登记的验收命令 ID。只读任务的 `allowed_globs` 为空。`upstream_artifacts` 在 M2 开启，M1 单任务可传空对象。

```json
{
  "schema_version": 1,
  "repo_id": "orch-pilot",
  "kind": "fix",
  "access": "write",
  "objective": "给状态列表增加稳定排序的复现测试并修复",
  "context_files": ["docs/status-format.md"],
  "allowed_globs": ["src/status/**", "tests/status_sort.rs"],
  "forbidden_paths": ["src/auth/**", ".git/**"],
  "checks": ["rust_status_test", "rust_fmt"],
  "upstream_artifacts": {},
  "attempt_timeout_s": 600,
  "task_deadline_s": 1500,
  "interaction_policy": "no_prompt",
  "second_review": "key_only"
}
```

**≤ 3 KB 验收包示例**。按照紧凑 JSON 的 UTF-8 序列化字节计算，硬上限 3,000 字节。先按字段限制摘要，溢出时删去可选预览并置 `truncated: true`，详情由受控产物 ID 查阅。必保留执行态、原因、验收总判定及适用的处置标识。

```json
{
  "schema_version": 1,
  "id": "t_01",
  "execution_state": "ready",
  "finalize_state": "pending",
  "reason_code": "checks_passed",
  "event_seq": 19,
  "worker": "sol",
  "quality_repairs": 1,
  "acceptance": "pass",
  "checks": {"rust_status_test": "pass", "rust_fmt": "pass", "diff_scope": "pass"},
  "diff": {"files": 3, "added": 42, "deleted": 7, "net_lines": 35},
  "second_review": {"status": "pass", "worker": "hydrogen", "trigger": "files_gte_3"},
  "artifacts": {"report": "a_01", "diff": "a_02"},
  "decision_token": "dec_01",
  "truncated": false
}
```

**CLI 契约**

- `orch wait <task_id|graph_id> [--timeout <duration>]` 等执行终态。退出码 `0=ready`、`10=needs_brain`、`11=failed/skipped`、`12=timed_out`、`13=canceled`、`20=本地等待超时`、`21=ID 不存在`、`22=运行时不可用`。本地等待到期只结束观察。重挂已终态 ID 立即返回。终止等待进程时，任务由 `task_cancel` 单独控制。
- `orch status <task_id|graph_id> [--json]` 读取一次快照。成功读到记录即退出 `0`，缺失或不可用沿用 `21` 或 `22`。`serve`、`wait`、`status` 支持同一 `--config`，避免宿主不同工作目录读错库。

## 4. 状态机、路由规则与双轨降级机制

```text
queued --> running --> verifying ---------------> ready
            ^   |       |   |                        |
            |   |       |   +--> reviewing ----------+
            |   |       |           |
            |   |       |           +--> needs_brain
            |   |       +--------------> needs_brain (3rd quality failure)
            |   |       |
            +---|-------+ repair with same session (max 2)
            |   |
            +---+ channel fault: switch Sol -> Hydrogen once

Any live state --> canceled / timed_out / failed
queued dependent --> skipped (prerequisite cannot provide input)

Execution terminal --> finalize pending --> merging    --> merged
                                      \--> discarding --> discarded
```

`ready` 表示当前候选通过本阶段生效的所有门。执行终态冻结证据，merge 只接收 `ready`，discard 接收任意执行终态。处置过程中另存 `finalize_state`，Git 冲突等可恢复错误回到 `pending` 并保存原因。清理状态独立记录，重试清理沿用既有处置结果。并发取消与完成通过 SQLite 条件更新仲裁，最先提交的合法状态转换生效。

路由按 `access` 与 `kind` 确定。侦察、常规只读评阅首选 Hydrogen，写任务首选 Sol。质量修复留在原执行器和会话。`attempt_timeout` 默认 10 分钟，按任务覆盖，自每次 worker 进程启动或网关接单起计。`task_deadline` 默认 25 分钟，自单任务入队或 DAG 节点所需依赖均满足并进入可运行队列时起计，覆盖后续排队、执行、机验、二审和降级。各阶段实际预算取本阶段上限与剩余总期限的较小值。图另有从受理开始计的总期限，默认 75 分钟。等待人工批准合并发生在执行终态之后，合并复验使用单独操作期限。

| 分类 | 判定信号 | 状态与动作 |
| --- | --- | --- |
| 质量打回 | 测试失败、lint 失败、diff 范围越界 | 写入具体失败证据，使用原会话与原 worktree 修复，最多 2 次。第 3 次机验失败进 `needs_brain` |
| 断供 | 可归因到 AgentRouter 的 402 或协议等价码 | 记 `payment_required`，本次立即切到 Hydrogen，M2 将对应通道打开熔断 10 分钟 |
| 限流 | 429 或结构化限流事件 | 记 `rate_limited`，立即切备路，M2 按 `Retry-After` 冷却，缺值用 60 秒 |
| 尝试超时、断连 | worker 超出尝试上限、结构化断连或已确认的网络断开 | 记 `attempt_timeout` 或 `disconnected`，关闭 Sol 进程树后立即切备路。M2 累计连续 3 次同类故障后熔断 2 分钟 |
| 验收环境故障 | 命令无法启动、构建工具缺失、验收命令超时、输出协议不完整 | 保留证据供 `needs_brain` 诊断，质量计数保持原值。明确的协议通道故障可归入降级 |
| 策略或配置错误 | 线路、模型、权限或输入数据无法满足运行约束 | 拒绝派单或 `needs_brain`，落具体原因，质量计数保持原值 |
| 总期限、主动取消 | 总期限耗尽或收到已登记取消 | 停执行并落 `timed_out` 或 `canceled`，保留可收集证据 |

写任务的 `interaction_policy` 默认 `no_prompt`。Sol 通道故障后立即路由到 Hydrogen，只开放已发布证据和基线的只读诊断，收集报告后进入 `needs_brain`，保留 Sol 半成品待核对。显式 `allow_human_prompt` 才允许 Hydrogen 在受控工作树继续写，GemLatch 原生 Allow 必须由人确认，拒绝或确认超时进 `needs_brain`。跨通道最多一次，复用任务累计质量预算。只有在目标工人对应会话可恢复时才开始质量修复，关联丢失进入 `needs_brain`。

**M2 熔断**。Circuit Breaker 按 `channel + provider + model` 持久化 `closed -> open -> half_open -> closed`。`open_until` 前新任务直走备路。期满由调度器只放一个合适的探测尝试，成功即清计数，通道故障按分类重新冷却。其余任务继续走可用备路。只有明确的基础设施故障改变熔断计数，正常通道回执即使随后机验失败，也能恢复该通道的计数。排队不占尝试次数，Hydrogen 备路失效时按剩余预算和失败类型落 `needs_brain` 或 `timed_out`。

**M2 异构二审**。`second_review = key_only | always | off`，默认 `key_only`。写任务通过机验后，`always` 全量触发，`off` 关闭自动触发，`key_only` 将下列三条以 OR 写入代码并记录命中项。

- 改动文件数 `>= 3`，按相对基线的完整 Git 变更集合计，重命名计一文件。
- 净改动 `> 150` 行，定义为 `abs(新增行总数 - 删除行总数)`，恰好 150 行不触发。另记新增与删除总量以评估阈值覆盖。
- 命中安全、鉴权、沙箱、并发、状态机、公共接口、持久化的硬编码路径规则。对规范化后的目录组件和文件主名做大小写无关匹配，覆盖 `security`、`auth`、`authn`、`authz`、`sandbox`、`concurrency`、`locks`、`state_machine`、`api`、`openapi`、`public`、`db`、`storage`、`persistence`、`migrations` 等明确标记，重命名前后路径均检查。二进制等行统计缺失时，必需证据不足转 `needs_brain` 或按 `always` 重新派单。

Sol 产出的候选由 Hydrogen 只读审，Hydrogen 写出的候选由 Sol 只读审。审阅回执绑定候选 OID 与 diff 摘要，`pass` 放行，`changes_requested`、`inconclusive` 或所需异构通道不可用均转 `needs_brain`。M1 仅将自动二审状态报为 `not_enabled_in_m1`，由 Neon 用证据拍板。

## 5. 执行器与 Worktree/DAG 详细设计

### 5.1 执行器 A · GemLatch / Hydrogen

- 接入 `gemlatch.exe`（例如 `C:\path\to\gemlatch.exe`）或其本机网关，复用其服务端验收门、批量队列、交叉审查、14 种退出码与紧凑 JSON 回执语义。首选直连 CLI 或本机网关，沿用网页与 Developer Mode 按需只读探仓能力，传递目标、路径和少量证据。
- 调用时显式关闭 GemLatch 的重复验收重试与自动交叉审查，复用其队列、网页会话和回执。OrchRuntime 统一执行机器验收和修复调度。M1 用脱敏样例逐项核实 14 类退出码、结构化回执、取消、续会话及关闭重复验收的实际参数。参数或能力未确认时将对应适配路径判为不可用。
- OrchRuntime 和既有派单入口统一走 GemLatch 的全局串行队列。读请求只授予读取和产物回传能力。若停止确认超时，任务按取消或期限进入终态，通道与 worktree 租约继续隔离，直至网关确认结算。迟到回执由 `attempt_id` 拒绝写入状态。

### 5.2 执行器 B · Codex CLI / Sol

- `codex_bin` 显式路径优先，其次探测 `%APPDATA%\npm\codex.cmd`，最后检查受控 PATH。已知本机路径为 `C:\Users\<you>\AppData\Roaming\npm\codex.cmd`。旧包装 `<user_home>\.gemini\config\mcp\codex-mcp-server.mjs` 由 Rust 子进程适配替代，启动、超时、降级和用量归运行时控制。
- 适配 `codex exec` 的结构化事件流与 `codex exec resume <session_id>`。解析器单独成模块，将结构化 stdout、stderr 和进程退出映射成统一 `WorkerEvent`。限制事件行长和缓冲，保留结构化通道分类，未知事件可跳过，缺少成功终结证据时返回解析失败。把会话 ID 与 `task_id + worker + worktree` 绑定，质量修复传验收摘要并按精确 ID resume。M1 用本机 CLI 帮助和脱敏样例验证 `--json`、stdin 输入、事件及 resume 参数。
- 模型白名单初始只允许 `agentrouter/gpt-6.2-sol`。启动时校验配置，执行与续会话强制应用受控模型和 AgentRouter provider 配置。拒绝请求级模型或线路覆盖。用受控配置和结构化回执核查有效线路，发现漂移或无法验证配置时关闭执行。CLI 运行在任务 worktree，启用工作区写入沙箱与非交互权限策略。`.cmd` 通过受控 `cmd.exe` 调用固定 shim，校验路径和参数，简报从 stdin 传递。
- Windows 进程运行器为每次尝试建独立 **Job Object**，设置 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`（`KILL_ON_JOB_CLOSE`）。优先在 `CreateProcessW` 时用 `PROC_THREAD_ATTRIBUTE_JOB_LIST` 绑定，初始线程挂起直至校验就绪。Job 句柄不可继承，限制继承句柄范围，禁止 breakaway。绑定失败直接终止启动并记错。取消、超时和服务退出关闭 Job，检查进程树退出后释放 worktree；意外退出由最后 Job 句柄关闭触发回收。机验子进程采用同一运行器与独立 Job。

### 5.3 工作树、机验与处置

1. 每个可写任务从已解析的基线 OID 建独立 `git worktree` 与 `orch/<task_id>` 分支，登记 Git 归属、路径和引用。执行器仅获取任务路径、输入产物及最低所需权限。运行时保护管理目录、Git 元数据和原工作区，工作树隔离配合 Windows 权限边界与沙箱。
2. 验收依次读取完整变更集合、执行路径规则、运行已登记的测试与 lint，再复查文件数、摘要及改动范围。路径检查覆盖相对基线的已提交差异、暂存、未暂存及未跟踪文件，并单独检查意外的忽略文件。仓库路径统一 `/` 和 Windows 大小写，拒绝绝对路径、逃逸段、ADS、越界重解析点。重命名检查两端。`context_files` 是只读参考，`allowed_globs`、`forbidden_paths` 按“禁改优先、必须命中允许”判断。运行时保护项包含 `.git` 文件、Git 元数据和管理路径，并与简报禁改项取并集。测试产物写入受控缓存或经验证的生成目录。复查通过后由运行时冻结已验收候选提交，机器证据绑定基线、候选 OID 与固定 diff。
3. `task_collect` 生成 `decision_token`，服务端绑定 ID、执行版本、候选 OID、目标引用和目标 OID、验收与审阅证据。Neon 选择 `merge` 或 `discard` 及清理行为。merge 按仓库目标串行执行，在受控的 detached 集成 worktree 从已确认目标 OID 合并批准的候选提交，执行集成验收，用 `git update-ref <ref> <new_oid> <old_oid>` 安全前移本地目标引用。目标必须是管理员登记并授权运行时独占更新的未检出集成分支，每次更新前复查检出状态。目标已检出、引用漂移、候选变化、冲突或集成验收失败都停止更新引用。目标变化要求重新 collect 并拍板。
4. 更新前持久化处置意图与计划的新旧 OID。重启时按 Git 引用、处置记录和候选提交对账，已提交的 Git 更新补写结果，歧义转人工。discard 先记账并保留必要产物。只有收到 `cleanup=remove` 且执行器、读者和下游引用归零，才调用 `git worktree remove`，再清理运行时 owned refs。路径校验或文件锁失败单记 `cleanup_pending`，避免强删或重复合并。

### 5.4 DAG 继承、产物协议与路径互斥

- `dispatch_graph` 检查节点 ID 唯一、依赖存在、无环、仓库一致、结果节点为可写叶节点或指定的最终代码节点。每个写节点可指定一个代码父节点 `base_from`，从其已冻结且执行通过的 commit 建 worktree。多个输入节点可以汇入产物。多个代码头通过显式集成节点收敛，或将互斥代码线的最终提交列入 `result_node_ids`，由 finalize 按固定拓扑序合并并复验组合结果。
- 只读 `recon/review` 直接读取基线或经只读挂载的上游 worktree / 固定 diff，登记读租约，不另建 worktree。普通依赖等待上游 `ready`。有 `review_of` 的显式审阅节点在父节点机验通过后的 `reviewing` 阶段即可消费其冻结候选，完成后回填父节点审阅门。自动二审优先复用匹配的显式异构审阅节点，无匹配则生成一个内部审阅节点。无有效上游的后继节点标 `skipped`，独立分支可完成。图聚合在全部节点终态时发布，全部节点 `ready` 才可整体 merge。未通过时按 `canceled > timed_out > needs_brain > failed > skipped` 选择图状态，并保留各节点原始原因。
- `upstream_artifacts` 声明逻辑名和引用。例如 `"upstream_artifacts": {"repro": "{{recon.report_path}}", "candidate": "{{fix.diff_path}}"}`。占位符仅支持已声明依赖的 `{{node_id.report_path}}` 和 `{{node_id.diff_path}}`，运行前由服务端解析为受控只读路径。发布记录包含产物 ID、类型、相对路径、生产者节点、候选 OID、字节数和 SHA-256。先完成文件发布与校验，再登记 SQLite 并解锁后继。缺失、过期、摘要不符或引用越权直接拒绝，内容不进入 shell 拼接。
- M2 `sol_max_parallel=5`（建议结合本机 CPU/内存与 AgentRouter 并发限流按需微调，遇到 429 触发熔断/退避）。按仓库在入队阶段把 `allowed_globs` 投影成精确文件或其最近的字面目录前缀，检验前缀祖先关系。复杂 glob 保守扩大范围，无法证明互斥视为重叠。同一锁覆盖请求入队、依赖变更及领取执行槽，避免两个并发请求同时获准。`reject` 返回冲突节点和规则。默认 `serialize` 按入队序等待，DAG 内重叠写节点须形成明确的代码继承链，无法形成安全继承时拒单。无继承关系的同一目标任务等待前项处置后重新解析基线。机验再核对实际 diff，跑偏按质量打回。
- Rust worktree 默认独立构建目录，可配置共享 `CARGO_TARGET_DIR`。建议按仓库、工具链、目标平台及构建配置分桶，目录置于受控本地盘并测量 Cargo 锁竞争、冷启动和占盘。任务内构建、测试和 lint 使用同一约定，结果异常或并行等待偏高时切回每任务缓存。构建缓存位于 Git diff 范围之外。

## 6. 数据模型（SQLite）与配置规范

SQLite 本地 WAL，外键开启，写连接由调度器单所有者维护，读连接设 `busy_timeout`。CLI 用只读方式打开活跃 DB，短事务读取，服务初始化及测试覆盖 WAL sidecar 可用性。迁移按版本执行，状态、事件与账本事实同事务。工人启动、文件发布和 Git 操作以意图与完成记录衔接，恢复时对账。服务启用命名互斥量防止同一库双调度。

| 表 | 核心字段与索引 |
| --- | --- |
| `repos` | `id` PK，`root` UNIQUE，`target_ref`，`policy_version` |
| `tasks` | `id` PK，`repo_id` FK，`graph_id` FK 可空，`node_id`，`brief_json`，`base_oid`，`candidate_oid`，`execution_state`，`finalize_state`，`reason_code`，`deadline_at`，`quality_repairs`，`revision`。索引 `(execution_state, deadline_at)`，UNIQUE `(graph_id, node_id)` |
| `graphs`, `graph_edges` | 图 ID、`result_node_ids`、状态及截止时间。边存 `from_task_id`、`to_task_id`、`edge_kind`，联合主键，索引 `to_task_id` |
| `attempts`, `worker_sessions` | 尝试的 `task_id`、编号、阶段、工人、时限、输出原因、开始与结束、`session_id`。会话绑定任务、工人、模型、`worktree_id`。唯一 `(task_id, attempt_no)` |
| `worktrees`, `artifacts` | 任务、分支、根路径、基线/头 OID、写锁及清理状态。产物记录发布尝试、相对路径、摘要、长度、类型和读取引用计数 |
| `check_runs`, `review_runs` | `task_id`、`candidate_oid`、输入摘要、规则或 reviewer、判定、截止时间、证据产物 ID |
| `events`, `ledger_entries` | `seq` INTEGER PK；对象、时间、路由、阶段、失败类、耗时和可获得的 Token/费用。按 `(object_id, seq)` 与 `(occurred_at, channel)` 查询，缺失用量保留 NULL |
| `channel_breakers` | `(channel, provider, model)` PK，`state`，连续故障数，`open_until`，探测租约 |
| `requests`, `finalizations` | `(tool, request_id)` 唯一，载荷摘要、回执；处置记录含批准 digest、动作、目标旧/新 OID、操作阶段及清理状态 |
| `runtime_state`, `path_reservations` | 服务心跳、启动标识、迁移版本，及 M2 每仓库归一化路径占用和任务归属 |

恢复时把超期限任务标为 `timed_out`，重新装载仍有效的 `queued`。失去所有者的运行中尝试以 `runtime_interrupted` 落账，先核实 Job 或网关闭合、工作树与候选版本，再决定安全恢复，无法核实则 `needs_brain`。敏感环境值、私密端点和原始命令输出经脱敏和有界保存策略处理。报告统计执行结果、质量修复、分通道故障、降级率、队列/执行耗时 P50/P95、二审和已知用量覆盖率，全部用 UTC 时间范围。

以下为 `orch.toml` 示例。显式二进制路径可按本机设置，省略 `codex_bin` 即自动探测。`*_env` 只存环境变量名。时间及并发字段在启动时校验，质量修复上限锁定 2 次，Hydrogen 并发锁定 1。模型和线路覆盖由白名单校验拦截。M1 写任务有效并发为 1，M2 启用互斥调度后使用配置值。

```toml
schema_version = 1

[runtime]
db_path = 'state\orch.sqlite3'
worktree_root = 'state\worktrees'
artifact_root = 'state\artifacts'
attempt_timeout_s = 600
task_deadline_s = 1500
graph_deadline_s = 4500
validator_timeout_s = 180
finalize_timeout_s = 300
wait_interval_ms = 500
quality_repair_limit = 2
second_review = "key_only"
interaction_policy = "no_prompt"
sol_max_parallel = 5
path_conflict_policy = "serialize"

[workers.hydrogen]
gemlatch_bin = 'C:\path\to\gemlatch.exe'
gateway_endpoint_env = "ORCH_GEMLATCH_LOCAL_ENDPOINT"
disable_gemlatch_acceptance_retry = true
max_parallel = 1

[workers.sol]
codex_bin = 'C:\Users\<you>\AppData\Roaming\npm\codex.cmd'
provider = "openai"
model = "gpt-5-codex"
allowed_providers = ["openai"]
allowed_models = ["gpt-5-codex"]
credential_env = "ORCH_SOL_CREDENTIAL"

[breaker]
payment_cooldown_s = 600
rate_limit_default_s = 60
transient_failures_to_open = 3
transient_cooldown_s = 120

[repos.orch-pilot]
root = 'D:\repos\orch-pilot'
target_ref = "refs/heads/orch/integration"
forbidden_paths = [".git/**", "local-config/**"]
# 设置后仅注入获准使用此缓存的 Rust 构建和验收子进程。
# cargo_target_dir = 'D:\orch-cache\orch-pilot\rust-1.100'

[repos.orch-pilot.checks]
rust_status_test = ["cargo", "test", "--locked", "--test", "status_sort"]
rust_fmt = ["cargo", "fmt", "--all", "--", "--check"]
```

## 7. 修正版端到端 0 弹窗工作流示例

场景为试点仓库的 `status` 列表在相同时间戳时排序不稳定。Neon 通过已登记的 MCP 和后台命令权限调用 `dispatch_graph`，设置 `interaction_policy=no_prompt`，指定 `fix` 为结果节点。交付 diff 示例涉及三个文件，命中 `key_only` 的文件数阈值。

| 次序 | 节点与执行 | 产物与门 |
| --- | --- | --- |
| 1 | `recon` · Hydrogen 只读侦察基线，定位排序比较器，给出复现输入及修复方案 | `report_path`。Developer Mode 仅读，0 弹窗 |
| 2 | `fix` · Sol 在独立 worktree 引用 `{{recon.report_path}}`，写复现测试、修复比较器、首次机验发现格式不符，原会话续修 | `rust_status_test`、`rust_fmt` 和 `diff_scope` 通过，冻结候选与 `diff_path`。全程非交互，0 弹窗 |
| 3 | `review` · Hydrogen 以 `review_of=fix` 只读审 `{{fix.diff_path}}`，对照复现与稳定排序要求 | 回传绑定 OID 的 `pass`，释放 `fix` 审阅门，0 弹窗 |
| 4 | `orch wait g_01` | 派单拿到图 ID 后即后台挂起。图 `ready` 时命令退出，平台原生事件自动唤醒 Neon |
| 5 | `task_collect` → `task_finalize` | Neon 收图级验收包，核对证据后发 `action=merge`，携带 `decision_token` 并确认 `cleanup=remove`。运行时复验集成树、更新目标引用并清理已释放的 worktree |

同一图若 Node 2 收到 402，运行时立即交由 Hydrogen 做只读诊断，图最终报告 `needs_brain`，待审节点因缺少通过机验的候选而 `skipped`。等待命令依然在图终态退出，由 Neon 决定后续。

## 8. 工程目录结构与技术栈选型

一个 Cargo package、一个 `orch.exe`，集成测试走真实 MCP 与 CLI 入口。运行时和平台绑定之间使用可注入的执行器、进程运行器、时钟和存储接口，便于在固定 Windows 环境用模拟通道验收失败路径。依赖版本在开工时按已核实工具链与握手互通性锁到 `Cargo.lock`。

| Rust crate 或工具 | 用途 |
| --- | --- |
| `clap`, `rmcp` | `serve/wait/status` 参数，以及 MCP stdio 适配与工具 schema |
| `tokio`, `tokio-util` | 异步 I/O、调度、期限与取消信号 |
| `serde`, `serde_json`, `toml` | 简报、回执、输出事件及启动配置严格解码 |
| `rusqlite` (`bundled`) | 内置 SQLite，迁移、事务与查询 |
| `windows-sys` | Win32 Job Object、进程创建、句柄与等待 |
| `globset`, `sha2`, `uuid` | 路径集合匹配、证据摘要和标识生成 |
| `thiserror`, `tracing`, `tracing-subscriber` | 分类错误和有界结构化诊断 |
| `git.exe`, `cargo` | 通过类型化参数运行 worktree、diff、引用更新和验收命令 |

```text
OrchRuntime/
  Cargo.toml
  Cargo.lock
  src/
    main.rs
    cli.rs
    config.rs
    mcp/                 stdio, tool schemas and handlers
    domain/              briefs, states, receipts and error codes
    scheduler/           queue, deadlines, routes, breaker and DAG
    executors/
      gemlatch/          client, receipts and session handling
      codex/             command, JSONL parser and session handling
    platform/            Windows process runner and Job Object
    git/                 worktrees, diff, ref updates and finalize
    acceptance/          path policy, checks and second review
    artifacts/           publishing, resolving and read leases
    store/               SQLite transactions, recovery and reporting
  migrations/
  tests/
    fixtures/            sanitized worker transcripts and Git cases
```

接口实现时以 OpenAI Codex CLI《Non-interactive mode》《Command line options》、Microsoft Win32《Job Objects》《UpdateProcThreadAttribute》、MCP Rust SDK `rmcp`、SQLite《Write-Ahead Logging》和 Git《git-update-ref》核对契约。本机版本、宿主事件与 GemLatch 行为由 M1 冒烟固化。

## 9. 分阶段实施路线图（M1 / M2 / M3）与验收标准

### M1 · 第 1 周 · 单任务核心闭环

以覆盖现行流程约 80% 的主要痛点为范围目标，优先解决人工派单、等待、杀进程、重复验收与手工收尾。先交付单任务闭环。

| 工日 | 开发任务 | 当日可验证产出 |
| --- | --- | --- |
| D1 | 定 MCP 与 CLI schema、状态转换和初始迁移，实测宿主后台权限与结束事件、Codex 首次与 resume、GemLatch 只读和关闭重复验收参数 | 试点仓库、入口及 rustfmt 可用性确认，记录超时、返回码、配置及受限能力 |
| D2 | 落 SQLite 事务、幂等入队、`dispatch/status/collect` 和 `orch wait`，实现模拟工人 | 重复派单只有一条任务，终态退出触发事件，查状态不写库 |
| D3 | 实现 typed Git worktree 与范围门、机验运行器、Job Object 和 Codex JSONL/session 适配 | Sol 在隔离树通过检查；Windows 取消和超时杀完整进程树；构建目录可清理 |
| D4 | 接 GemLatch 双通道、失败分类与 Sol→Hydrogen 降级，串接同会话质量修复、取消和两个超时 | 机验失败续修、402 只读备路、超时预算和结构化账本能逐项复现 |
| D5 | 实现 `task_finalize`、集成复验、显式清理和重启对账，补基础 `channel_health`，跑试点验收 | 本机从派单到收证合并，失败路径能保留证据并安全重试 |

**M1 DoD**

- [ ] 用 Antigravity 实测单任务成功和可诊断失败的后台等待，均由原生命令完成事件唤醒 Neon，期间模型轮询次数为 0。
- [ ] Sol 成功执行且检查失败后按原 session ID 修两次以内，第三次机验失败产生 `needs_brain`。测试、lint、允许外路径及禁止路径均有可核对回执。
- [ ] 用脱敏模拟故障注入 402、429、超时与断连，验证分类落账和 0 弹窗的 Hydrogen 只读降级；实机确认 GemLatch 只读、取消和单层重试。
- [ ] 启动会持有文件句柄的测试子孙进程，分别完成主动取消、尝试超时和杀 `orch serve`，确认 Job 内进程归零且 worktree 能安全移除。
- [ ] 用覆盖参数验证尝试上限、全任务期限以及 3,000 字节验收包边界。验证 CLI 退出码、重试前后 `request_id` 幂等、运行中服务中断回执。
- [ ] 走完 merge、discard、保留与确认删除，模拟目标推进、冲突、集成验收失败以及 Git 更新后重启。核实目标引用、原工作区与 SQLite 处置记录一致。

### M2 · 第 2 周 · DAG 编排与完整治理

| 工日 | 开发任务 | 当日可验证产出 |
| --- | --- | --- |
| D6 | `dispatch_graph`、拓扑调度、节点/图截止时间、取消传播与图级 wait | 有环拒绝，分支异常传播，图终态只触发一次观测退出 |
| D7 | 分支继承、产物发布/解析、只读挂载与清理引用计数 | 下游基线 OID 可查，产物摘要不匹配阻断，审阅读锁保护上游 |
| D8 | 最多 5 个 Sol 执行槽、glob 互斥、`serialize/reject` 与重新解析基线 | 互斥任务并行，重叠任务有可追踪的排队或拒单结果 |
| D9 | 硬编码异构二审门、显式审阅节点复用、持久化熔断和半开限流 | 边界用例、402 直走备路、重启后冷却保留且仅一个半开探测 |
| D10 | `ledger_report`、多图结果集成复验、端到端试点与故障演练 | 八工具可全量枚举，完成第 7 章链路及统计对账 |

**M2 DoD**

- [ ] 完成第 7 章的双 Hydrogen 只读和单 Sol 写入链，实测 0 弹窗，验收、等待、审阅、合并与清理证据齐全。
- [ ] 覆盖分支继承、缺失/串改产物、五并发上限、Windows 大小写和新建文件重叠，以及多代码头冲突后的引用安全。
- [ ] 验证 2/3 文件、净 150/151 行及七类高风险路径边界，验收证据绑定候选版本，适配显式审阅与自动触发。
- [ ] 模拟 402 后 10 分钟冷却及半开恢复，覆盖 429 与瞬态错误；用任务抽样对 `ledger_report` 的分类、次数、耗时和缺失用量标记对账。

### M3 · 样本充足后演进

- 以可归因样本为起点，建议至少 100 个可复盘任务，覆盖质量打回、通道降级和两类渠道成功样本，由项目维护者确认门槛。基于账本做离线对照和影子路由，记录首验通过率、成功率、P95 耗时、降级率与计量覆盖率。学习路由上线仍受路径权限、模型白名单、期限与机验门约束。
- 独立设计 Sol raw API 适配器，先用契约及录制回放评价会话恢复、时限、错误分类和用量精度，实渠道进入白名单须由项目维护者批准。Neon 与 Hydrogen 继续使用各自既定入口。
- 有新增通道需求再抽取插件协议。插件统一声明读写、会话、取消、并发与计量能力，挂接受控路由和相同验收状态机。

**M3 DoD**。样本口径及评估基线落账，影子路由有可审计差异和确定性回退。raw API 和插件逐项通过既有会话、错误、隔离及机验契约后才能启用。

## 10. 风险清单与待项目维护者拍板项

| 风险 | 影响 | 处置与验证负责人 |
| --- | --- | --- |
| Antigravity 的后台退出事件、最长挂起时长或 MCP 进程生命周期不符 | 自动唤醒闭环无法验收 | M1 D1 由实施负责人用本机会话验证正常和非零退出、长等待与进程存活，项目维护者确认部署入口 |
| GemLatch v0.5.1 的验收关闭、取消和 resume 参数存在差异 | 双层重试、漏弹窗约束或通道长时间占用 | 适配负责人用安全样例逐条核实和固定协议，按能力关闭不满足的动作 |
| Codex shim、JSONL 或模型生效配置变动 | 续会话丢失、误切线路、故障归因失真 | 适配负责人固定经冒烟的本机 CLI 版本及配置，升级需回归样例和有效线路检查 |
| Windows Job 嵌套、文件锁、大小写或重解析路径 | 进程未回收、清理失败、范围规则漏判 | Windows 负责人验证宿主下 Job 绑定、取消和崩溃，异常保留 worktree 与事件待复核 |
| finalize 写引用与 SQLite 跨系统提交 | 断电、并发 Git 操作或误处置 | Git 负责人采用旧 OID 校验、持久化意图与恢复对账，用一次真实目标推进和中断演练核对 |
| glob 静态证明保守，Rust 共享缓存发生锁竞争 | DAG 被串行或并行变慢 | M2 负责人记录冲突规则、排队耗时和缓存争用，核验分桶和退回独立缓存 |
| 两通道同故障或净改动阈值未捕捉等量重写 | 降级停在 `needs_brain`，部分任务需人工审 | 项目维护者确认人工介入条件及审阅口径，用 `added + deleted` 指标复盘阈值覆盖 |

**待项目维护者拍板**

- [ ] 指定 M1 现有试点仓库、未检出的本地集成目标引用、验收命令 ID、全局禁改路径及部署操作者。
- [ ] 确认 Antigravity 唤醒验证为首日开工门，确认原生事件覆盖后台命令成功与非零退出。
- [x] 批准 `no_prompt` 为默认，写任务故障降级到 Hydrogen 只读诊断并交回 Neon；逐单授权 Allow 的场景按 `allow_human_prompt` 执行。
- [x] 确认只锁 `agentrouter/gpt-6.2-sol`，M1 使用 10 分钟尝试期限、25 分钟任务期限和两次质量修复，M2 使用相应持久化熔断策略。
- [x] 确认 `key_only` 默认、净行数计算口径和试点仓库的高风险目录命名覆盖。
- [x] 确认 M2 Sol 并行上限 5、路径冲突默认串行，及缓存分桶与集成分支策略。
- [x] 确认 merge/discard 必须通过 Neon 的 `decision_token`，清理由显式 `retain/remove` 决定，并裁定失败产物保留周期。
- [ ] 签署 M1/M2 DoD，确定 M3 样本门槛与启用 Sol raw API 的审批点。
