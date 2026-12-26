# 验收、二审与运行记录

## 确认本机版本

```powershell
orch --version
orch check-config --config .\orch.toml
orch check-config --config .\orch.toml --check-ledger
orch check-reviewer --config .\orch.toml --port 3006
```

`source` 指纹取自构建时的 Cargo 清单、锁文件、构建脚本、源码和迁移文件。构建时统一 LF 与 CRLF。核对本机多个入口时另存完整 SHA-256 和 Git 提交。默认配置检查只验证文件和运行时规则。`--check-ledger` 以只读方式检查现有数据库绑定的配置规范路径和生效指纹，缺库或不匹配返回 `ledger_match=false` 和退出码 10。不要用它初始化数据库。

`check-reviewer` 检查本地可执行文件和回环地址的健康响应。可用 `--port` 指定启动器使用的端口，省略时读取配置指定的环境变量。退出码 0 表示本地就绪，10 表示未就绪，22 表示配置无效。此探测不派单，结果中的 `upstream_verified=false` 表示仍未验证上游模型和审阅者身份。

## 写任务的自动验收

已注册仓库沿用命名检查。临时写任务按相对基线的实际变更决定检查，重命名同时考虑旧路径和新路径。所有临时写任务保留路径和空白检查。人工合并到临时引用前会在集成工作树复验。

| 改动 | 自动检查 | 收据的关键字段 |
| --- | --- | --- |
| 根目录有 Cargo.toml | 现有 `cargo test` | `cargo_test` |
| Python 文件或项目配置 | 逐文件编译改动的源文件，不写 pyc。在项目根、test 和 tests 下发现测试，按项目配置与测试形式选择 unittest 或 pytest | `python_compile`、`python_unittest`、`python_pytest` |
| JS、TS、JSX、Vue、Svelte 或前端项目配置 | 寻找最近的 package.json，依次运行已有的 typecheck、type-check、lint、test、build 脚本。缺少静态检查脚本时对普通 JS 运行 `node --check` | `npm_typecheck`、`npm_type_check`、`npm_lint`、`npm_test`、`npm_build`、`node_check` |
| 混合项目 | 对每个受影响的项目执行对应检查，同名项加序号 | 如 `python_unittest_2` |

未发现测试时标记 `python_tests`、`javascript_tests` 或 `functional_tests` 为 `not_run`。缺少适用的 TS 等静态检查时标记 `frontend_static_check=not_run`。这些标记允许人工判断，不能作为功能测试通过的依据。发现测试但缺少运行器、Python 未收集到用例、命令失败、验收修改候选文件，均阻止通过。特殊布局和自定义检查请注册仓库。

新增的语言检查使用基础环境变量白名单或 `acceptance_env_allowlist`。请预先在调度器可用的环境中准备 Python、pytest、Node 和所需依赖。运行时不主动安装依赖，npm 使用离线模式，并跳过前后置生命周期脚本。修改 npm 脚本、删除 package.json 或伴随 npm 配置改动时，使用注册仓库检查。项目命令仍可访问当前用户的资源，只对可信代码启用。

### 如何决定能否合并

写任务收据及终态事件的 `acceptance_grade` 使用最新一轮验收证据。历史任务、未执行验收的任务和读任务可以没有等级。修复前一轮的通过记录不能补齐当前缺失的测试。

| 等级 | 本轮证据 | 决策 |
| --- | --- | --- |
| A | 检查全部通过，至少一项测试实际通过，存在 `orch_functional_tests=pass` | 可继续评估其他自动合并条件。集成工作树也要达到 A |
| B | 有项目检查，但缺少可确认的功能通过数，或前端静态检查缺失 | 人工核对，不能自动合并 |
| C | 仅有范围或空白检查，测试未运行、全跳过或缺失部分测试 | 补齐证据或人工判断，不能自动合并 |
| D | 检查失败、超时、取消或输出与证据不完整 | 验收失败，核对失败项 |

只看进程退出码无法确定通过用例数。运行时识别 unittest、pytest、Cargo、Node 测试运行器、Jest 和 Vitest 的摘要。注册仓库的可信包装脚本也可在核对真实测试结果后独占一行输出 `ORCH_TESTS_PASSED=5`，数字必须来自实际通过数。`orch_functional_tests` 为运行时保留名。只有 B、C 级这一项受限时，写任务可进入 `ready` 且验收为 `inconclusive`。仍须检查候选差异及二审结论。

## 调度与二审

- DAG 的 `review_of` 等待候选提交，`depends_on` 等待上游 Ready。审阅目标只写在 `review_of`。直接重复和跨多个节点的候选、审阅与 Ready 等待环都会在入队前被拒绝。
- 二审策略按任务、运行时、默认 `key_only` 的顺序生效。`off` 跳过普通改动二审和额外 API 探测。敏感路径、二进制变更及缺失的冻结统计仍要求独立审阅。开启 API 探测时，公共 API 变化、风险未知或信号不可用也按高风险处理。
- 高风险改动要求不同执行通道、冻结提交 OID 匹配、审阅证据落盘。缺失时不能进入 Ready。普通二审的 Hydrogen 不可用时可转 Sol，同通道复审不能自动合并。`review_assurance` 区分 `independent`、`same_channel`、`unreviewed` 与 `unknown`。审阅结果另见 `review_verdict`，独立审阅也可能要求修改。
- 若写入范围全部命中敏感路径，调度器在作者调用前预检独立通道。实际差异要求独立二审时会再次预检。失败时核对 `reviewer_preflight_failed` 与 `timing_ms.review_preflight`。退出、超时与本地拦截分开记账。
- 审查结果允许本地提取代码块、清除开头的 BOM 或修复末尾多余的逗号。冲突结论、重复关键字段、单列的阻塞发现、超过 32 KiB 的摘要会阻止通过。结构化 `pass` 携带非空 `blockers` 时按要求修改处理。自动合并必须有明确的空数组和匹配的候选 OID。
- 允许降级时先预留剩余时间的三分之一，上限为 Sol 的单次预算。Hydrogen 二审的本地排队最多使用该次预算的三分之一且至多 30 秒。排队失败不增加通道故障计数。取到名额后重新检查熔断状态。配置了本地端口时，取消和超时会在有限预算内尝试清理仍活跃、任务标记匹配的 GemLatch 实例。归属不明确或网关无响应时跳过远程取消。

## 可选调用预算

[配置样例](../orch.example.toml)中的 `[runtime.budget]` 默认注释。四个数值使用同一种单位，`daily_limit` 约束同一数据库中当天的调用，按 UTC 调用开始日累计。`task_limit` 跨日约束同一任务。`retry_limit` 额外约束同一任务后续执行尝试，二审单列。`reserve_per_call` 是每次准入前的预留额，最小为 0.000001。额度可设为 0 来阻止相应调用。

- `unit = "magpie_credits"` 要求 Sol 供应商为 `magpie`，并配置本机绝对路径 `usage_log`。只核算 Sol 的调用，含 Sol 兜底。每次读取新追加的用量，核对会话、请求模型、成功状态和输入、缓存、输出总量。Hydrogen 的费用需另行核算。
- `unit = "usd"` 使用工作进程上报的 `cost_usd`，省略 `usage_log`。只在工作进程能持续提供费用时启用。积分与美元各自记账。
- 预留先写入台账，并发调用共同占用额度。回报后用实际金额替换预留。单次实际费用可能超过预留，超额会影响下次准入。额度只覆盖本台账启用后的相关调用，无法约束其他进程的支出。
- `budget_charges` 按百万分之一单位记录 `micros`，状态为 `reserved`、`reported` 或 `unknown`。缺少可核对费用或恢复到未结算的预留时，当前 UTC 日或同一任务的后续同单位调用会因 `budget_usage_unknown` 被拦截。先核对用量来源，保留账本。离线对账报告不会写回或自动解除拦截。
- `daily_budget_exceeded`、`task_budget_exceeded`、`retry_budget_exceeded` 分别指向对应额度。调用前拒绝计入 `budget_check` 和 `blocked_attempts`，不计入模型调用次数。

## 单任务清理恢复

只处理已决定合并或丢弃且仍为 `cleanup_pending` 的任务。先确认读租约、下游依赖和路径占用均已解除，正常停止调度器。使用原绑定配置和实际任务标识执行以下命令。

```powershell
orch maint --config .\orch.toml --cleanup-task <task-id>
```

命令取得实例锁，核对配置、仓库、任务分支、工作树路径和目录身份。成功移除返回 0，仍待清理返回 10。身份缺失、权限不足、存在链接或重解析点时保留目录，核对归属后再处理。不要删除保留目录或手动改写台账。省略 `--cleanup-task` 会启动全局恢复和收尾对账。

## 故障与统计

| 现象 | 记录与处理 |
| --- | --- |
| 余额或积分不足、供应商明确返回支付错误 | `payment_required_402` 立即按通道、供应商和模型打开熔断。后续拦截为 `payment_circuit_open`。先核对上游余额，冷却期结束后允许一个探测尝试 |
| 限流 | 按重试时间或默认限流冷却期等待。收据的 `recommended_action` 提供下一步 |
| Codex 输出过长 | 诊断保留头尾，终态另存脱敏的 `terminal_error`。截断输出不会作为完整成功结果 |

`events.jsonl` 在任务终态写出，合并或丢弃可能在其后发生。要确认收尾结果，请收集最新回执或读取本机台账。`refs/orch/adhoc/*` 只表示临时引用，发布情况需独立记录。

- `timing_ms.queue` 从创建计到首次执行尝试开始，无执行尝试时为 null。`execute_queue`、`review_queue` 是调度器内的等待。`execute`、`verify`、`review` 计入活跃时长。`recovery_gap` 保存被打断阶段起点到恢复时的间隔，这段时间内实际工作量未知。
- 旧账本中带 `runtime_interrupted` 的验证记录在读取时归为恢复间隔，无需改写历史。`ledger_report` 输出 `stage_duration_ms`、`blocked_by_channel`、`queue_timeouts`。执行耗时分位数只纳入真实执行尝试。
- `attempt_metrics` 按实际调用顺序提供阶段、通道、用时、用量和已知费用。任务级用量及费用可为已知尝试的小计。报告应检查各字段覆盖率，缺失值保留为 null。用量不可直接换算为结算费用。

## 离线验证

```powershell
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --all-targets --locked --no-fail-fast -- --include-ignored --test-threads=3
```

Windows 集成测试使用临时仓库和模拟执行器。多语言用例需要 Python、Node.js 和 npm。可用 pytest 时会验证真实收集和执行，否则验证缺少运行器会导致验收失败。
