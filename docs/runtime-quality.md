# 验收、二审与运行记录

## 确认本机版本

```powershell
orch --version
orch check-config --config .\orch.toml
```

`source` 指纹取自构建时的 Cargo 清单、锁文件、构建脚本、源码和迁移文件。输出还包含目标和构建类型。它可用于对齐运行记录，Git 提交和二进制文件校验值需另行保存。配置检查成功代表文件可解析且满足运行时规则。仓库引用、程序可用性、环境变量和上游可用性需分别验证。配置错误只返回受控提示，避免回显 TOML 内容。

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

## 调度与二审

- DAG 的 `review_of` 等待候选提交，`depends_on` 等待上游 Ready。审阅目标只写在 `review_of`。直接重复和跨多个节点的候选、审阅与 Ready 等待环都会在入队前被拒绝。
- 二审策略按任务、运行时、默认 `key_only` 的顺序生效。`off` 跳过普通改动二审和额外 API 探测。敏感路径、二进制变更及缺失的冻结统计仍要求独立审阅。开启 API 探测时，公共 API 变化、风险未知或信号不可用也按高风险处理。
- 高风险改动要求不同执行通道、冻结提交 OID 匹配、审阅证据落盘。缺失时不能进入 Ready。普通二审的 Hydrogen 不可用时可转 Sol，同通道复审不能自动合并。`review_assurance` 区分 `independent`、`same_channel`、`unreviewed` 与 `unknown`。审阅结果另见 `review_verdict`，独立审阅也可能要求修改。
- 允许降级时先预留剩余时间的三分之一，上限为 Sol 的单次预算。Hydrogen 二审的本地排队最多使用该次预算的三分之一且至多 30 秒。排队失败不增加通道故障计数。取到名额后重新检查熔断状态。配置了本地端口时，取消和超时会在有限预算内尝试清理仍活跃、任务标记匹配的 GemLatch 实例。归属不明确或网关无响应时跳过远程取消。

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
