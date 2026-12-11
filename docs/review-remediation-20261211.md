# 2026-12-11 审查修复与生产落地记录

本记录对应《orch-runtime 项目审查报告》，并以生产分支 `0038c2f`（schema v7、Phase 2 resident scheduler）为集成基线。修复保留 Phase 2 的 scheduler、ad-hoc Git、自动合并保护、配置所有权和 token accounting 行为，数据库迁移至 schema v8。

## 已落地

- `ledger_report` 在 SQL 层按时间、仓库和 channel 过滤，游标绑定筛选条件并固定快照上界，返回稳定分页信息。
- `task_status` 按事件序号增量读取，图状态同时返回节点事件。
- finalize、auto-merge 和 graph finalize 共享 `finalize_timeout_s` 总预算，Git/验收命令使用剩余预算；取消、超时和 CAS 不确定状态可恢复并写入诊断事件。
- MCP stdio 与后台 MCP 队列并发处理请求，响应按 JSON-RPC ID 关联；支持 cancellation、重复 ID 防护、队列取消和安全退出收尾。
- Git、验收和 worker 对 stdout/stderr 截断或读取异常显式失败，产物包含哈希、保留字节数和完整性元数据；验收支持可选环境变量白名单。
- integration worktree 在创建前持久化登记，只有目录确认删除后才清除记录；维护命令 `orch maint --config <path>` 在停止状态执行恢复、引用对账和受保护清理重试。
- schema 版本高于程序支持范围时在 WAL/迁移前拒绝打开；迁移 `0008_review_queries.sql` 添加查询索引与 MCP cancellation 状态。

## 验证

在 Windows 生产兼容工作树执行：

```text
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --all-targets --locked
cargo test --all-targets --locked -- --include-ignored
cargo build --release --locked
```

所有普通及 ignored 测试通过。生产部署前已创建备份目录 `D:\orch-runtime\backups\review-20261211-140548`，包含可执行文件、配置和 SQLite 一致性备份；服务进程保持停止，便于完成替换和维护恢复。

部署完成后 `D:\orch-runtime\p2\orch.exe` 的 SHA-256 为 `A23223BB53920B7E0CB1F22FA4EEB07DAB62E9FE78287AC53D2C09B5B228AC45`。停止态维护命令返回恢复和对账计数均为 0；数据库已迁移到 schema v8，现有 10 条历史 `cleanup_pending` 记录因目录身份证据不足而保留，未执行无证据删除。

## 兼容边界

生产配置继续使用 provider `magpie`、model `agentrouter-2/gpt-6.2-sol`、reasoning `high`，不改变配置所有权指纹。数据库迁移是向前兼容的 schema v8；旧的 schema v4 审查副本 executable 不可直接覆盖生产 Phase 2 executable。
