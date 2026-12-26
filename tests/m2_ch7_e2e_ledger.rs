use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::{TimeDelta, Utc};
use orch_runtime::{
    acceptance::RealAcceptanceRunner,
    config::Config,
    domain::{
        Access, ExecutionState, InteractionPolicy, TaskBrief, RECEIPT_MAX_BYTES, SCHEMA_VERSION,
    },
    executors::{RealHealthChecker, RealWorkerExecutor},
    git::{is_valid_oid, resolve_oid, GitFinalizeHandler},
    mcp::McpServer,
    platform::{run_command_in_job, CommandSpec},
    scheduler::{AcceptanceRunner, Scheduler},
    store::{nearest_rank_percentile, NewLedgerEntry, Store},
};
use serde_json::{json, Value};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

fn run_git_sync(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_AUTHOR_NAME", "TestUser")
        .env("GIT_AUTHOR_EMAIL", "test@local.invalid")
        .env("GIT_COMMITTER_NAME", "TestUser")
        .env("GIT_COMMITTER_EMAIL", "test@local.invalid")
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .expect("git command should spawn");
    assert!(
        out.status.success(),
        "git {:?} failed: stdout={}, stderr={}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn init_ch7_sandbox_repo(dir: &Path) -> (PathBuf, String) {
    let repo_root = dir.join("repo");
    fs::create_dir_all(repo_root.join("src/status")).unwrap();
    run_git_sync(&repo_root, &["init", "-b", "main"]);
    fs::write(
        repo_root.join("src/status/mod.rs"),
        "pub fn status_code() -> i32 { 500 }\n",
    )
    .unwrap();
    run_git_sync(&repo_root, &["add", "-A"]);
    run_git_sync(&repo_root, &["commit", "-m", "initial ch7 baseline"]);
    let base_oid = run_git_sync(&repo_root, &["rev-parse", "HEAD"]);
    run_git_sync(
        &repo_root,
        &["update-ref", "refs/heads/orch/integration", &base_oid],
    );
    (repo_root, base_oid)
}

fn parse_tool_text(resp: &Value) -> (bool, Value) {
    let result = resp.get("result").expect("jsonrpc result");
    let is_err = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let text = result["content"][0]["text"]
        .as_str()
        .expect("tool content text");
    let parsed: Value = serde_json::from_str(text).expect("tool json text");
    (is_err, parsed)
}

fn spawn_health_server() -> (u16, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        while let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 256];
            let _ = stream.read(&mut buf);
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{\"status\":\"ok\",\"delegate\":true}");
        }
    });
    (port, handle)
}

#[tokio::test]
async fn ch7_e2e_no_prompt_3_node_dag_repair_review_collect_merge_cleanup_and_ledger() {
    let dir = tempdir().unwrap();
    let (repo_root, initial_oid) = init_ch7_sandbox_repo(dir.path());
    let (port, _health_thread) = spawn_health_server();
    let env_name = "ORCH_TEST_CH7_HYDRO_EP_1";
    unsafe {
        std::env::set_var(env_name, format!("http://127.0.0.1:{port}"));
    }

    // GemLatch shim: handles `recon` and `review` templates without prompts.
    let gem_ps1 = dir.path().join("gemlatch_ch7.ps1");
    let gem_cmd = dir.path().join("gemlatch.cmd");
    let gem_log = dir.path().join("gemlatch_calls.log");
    fs::write(
        &gem_ps1,
        format!(
            r#"
$rawArgs = $env:GEM_SHIM_ARGS
Add-Content -Path '{}' -Value $rawArgs

$taskFile = ''
$reportPath = ''
$template = ''
for ($i = 0; $i -lt $args.Count; $i++) {{
    if ($args[$i] -eq '--task-file' -and ($i + 1) -lt $args.Count) {{ $taskFile = $args[$i + 1] }}
    if ($args[$i] -eq '--report-path' -and ($i + 1) -lt $args.Count) {{ $reportPath = $args[$i + 1] }}
    if ($args[$i] -eq '--template' -and ($i + 1) -lt $args.Count) {{ $template = $args[$i + 1] }}
}}

if ($rawArgs -match '--acceptance' -or $rawArgs -match '--cross-review') {{
    Write-Error 'unexpected --acceptance or --cross-review flag'
    exit 2
}}

if ($template -eq 'recon') {{
    $reconText = "Repro confirmed: src/status/mod.rs returns 500 instead of 200."
    [System.IO.File]::WriteAllText($reportPath, $reconText)
    Write-Output '{{"task_id":"gl_recon","status":"completed","session_id":"hydro_recon_1","summary":"Repro confirmed: src/status/mod.rs returns 500 instead of 200."}}'
    exit 0
}}

if ($template -eq 'review') {{
    if ($rawArgs -notmatch '--task-reasoning[" ]+deep' -or $rawArgs -match '--web-model') {{ exit 13 }}
    $brief = [System.IO.File]::ReadAllText($taskFile)
    if ($brief -notmatch '(?m)^- diff: (.+)$') {{
        Write-Error "missing diff upstream artifact in review brief: $brief"
        exit 3
    }}
    $diffPath = $Matches[1].Trim()
    if (-not (Test-Path $diffPath)) {{
        Write-Error "diff artifact path does not exist: $diffPath"
        exit 4
    }}
    $diffText = [System.IO.File]::ReadAllText($diffPath)
    if ([string]::IsNullOrWhiteSpace($diffText)) {{
        Write-Error "diff artifact is empty: $diffPath"
        exit 5
    }}
    $candOid = (git rev-parse HEAD).Trim()
    if ([string]::IsNullOrWhiteSpace($candOid)) {{
        Write-Error "failed to resolve candidate_oid via git rev-parse HEAD"
        exit 5
    }}
    [System.IO.File]::WriteAllText($reportPath, "Reviewed candidate $($candOid): pass")
    $summaryObj = (@{{ verdict = 'pass'; candidate_oid = $candOid }} | ConvertTo-Json -Compress)
    $outObj = (@{{
        task_id = 'gl_review'
        status = 'completed'
        session_id = 'hydro_review_1'
        summary = $summaryObj
        usage = @{{ input_tokens = 80; output_tokens = 20 }}
    }} | ConvertTo-Json -Compress)
    Write-Output $outObj
    exit 0
}}

Write-Error "unexpected template: $template"
exit 6
"#,
            gem_log.to_string_lossy().replace('\'', "''")
        ),
    )
    .unwrap();
    fs::write(
        &gem_cmd,
        format!(
            "@echo off\r\nset \"GEM_SHIM_ARGS=%*\"\r\npowershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"{}\" %*\r\n",
            gem_ps1.display()
        ),
    )
    .unwrap();

    // Codex shim: supports `--version`, `exec` (writes 3 files, 1st attempt fails check),
    // and `exec resume` (fixes check failure).
    let codex_ps1 = dir.path().join("codex_ch7.ps1");
    let codex_cmd = dir.path().join("codex.cmd");
    let codex_log = dir.path().join("codex_calls.log");
    fs::write(
        &codex_ps1,
        format!(
            r#"
$rawArgs = $env:CODEX_SHIM_ARGS
if ($rawArgs -match '--version') {{
    Write-Output 'codex-cli 0.1.0'
    exit 0
}}
$stdinText = [Console]::In.ReadToEnd()
Add-Content -Path '{}' -Value "$rawArgs || STDIN: $($stdinText -replace "`r|`n", ' ')"

$modPath = Join-Path (Get-Location) 'src\status\mod.rs'
$helperPath = Join-Path (Get-Location) 'src\status\helper.rs'
$testsHelperPath = Join-Path (Get-Location) 'src\status\tests_helper.rs'

if ($rawArgs -match 'exec resume') {{
    if ($stdinText -notmatch 'check_status failed') {{
        Write-Error 'missing check_status failure feedback on resume stdin'
        exit 4
    }}
    [System.IO.File]::WriteAllText($modPath, "pub mod helper;`npub mod tests_helper;`npub fn status_code() -> i32 {{ 200 }}`n")
    Write-Output '{{"type":"thread.started","thread_id":"thr_ch7_fix"}}'
    Write-Output '{{"type":"item.completed","item":{{"id":"m2","type":"agent_message","text":"Fixed status_code to 200"}}}}'
    Write-Output '{{"type":"turn.completed","usage":{{"input_tokens":150,"output_tokens":40}}}}'
}} else {{
    if ($stdinText -notmatch '(?m)- repro: (.+)$') {{
        Write-Error "missing repro upstream artifact in codex stdin"
        exit 2
    }}
    $reproPath = $Matches[1].Trim()
    if (-not (Test-Path $reproPath)) {{
        Write-Error "repro artifact path does not exist: $reproPath"
        exit 3
    }}
    [System.IO.File]::WriteAllText($modPath, "pub mod helper;`npub mod tests_helper;`npub fn status_code() -> i32 {{ 503 }}`n")
    [System.IO.File]::WriteAllText($helperPath, "pub fn is_ok(code: i32) -> bool {{ code == 200 }}`n")
    [System.IO.File]::WriteAllText($testsHelperPath, "pub fn sample_code() -> i32 {{ 200 }}`n")
    Write-Output '{{"type":"thread.started","thread_id":"thr_ch7_fix"}}'
    Write-Output '{{"type":"item.completed","item":{{"id":"m1","type":"agent_message","text":"First attempt wrote 3 files"}}}}'
    Write-Output '{{"type":"turn.completed","usage":{{"input_tokens":100,"output_tokens":30}}}}'
}}
exit 0
"#,
            codex_log.to_string_lossy().replace('\'', "''")
        ),
    )
    .unwrap();
    fs::write(
        &codex_cmd,
        format!(
            "@echo off\r\nset \"CODEX_SHIM_ARGS=%*\"\r\npowershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"{}\"\r\n",
            codex_ps1.display()
        ),
    )
    .unwrap();

    let check_ps1 = dir.path().join("check_status.ps1");
    fs::write(
        &check_ps1,
        r#"
$content = Get-Content -Raw 'src\status\mod.rs'
if ($content -match '200') { exit 0 }
Write-Error 'check_status failed: expected 200'
exit 1
"#,
    )
    .unwrap();

    let cfg_path = dir.path().join("orch.toml");
    let toml_str = format!(
        r#"
schema_version = 1

[runtime]
db_path = "state/orch.sqlite3"
worktree_root = "state/worktrees"
artifact_root = "state/artifacts"
wait_interval_ms = 50
validator_timeout_s = 30
second_review = "key_only"
interaction_policy = "no_prompt"

[workers.hydrogen]
gemlatch_bin = '{}'
gateway_endpoint_env = "{env_name}"

[workers.sol]
codex_bin = '{}'
provider = "openai"
model = "gpt-5-codex"
credential_env = "ORCH_SOL_CREDENTIAL"

[repos.orch-pilot]
root = '{}'
target_ref = "refs/heads/orch/integration"

[repos.orch-pilot.checks]
check_status = ["powershell", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", '{}']
"#,
        gem_cmd.to_string_lossy().replace('\\', "\\\\"),
        codex_cmd.to_string_lossy().replace('\\', "\\\\"),
        repo_root.to_string_lossy().replace('\\', "\\\\"),
        check_ps1.to_string_lossy().replace('\\', "\\\\"),
    );
    fs::write(&cfg_path, toml_str).unwrap();
    let cfg = Config::load(&cfg_path).unwrap();

    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    let store_arc = Arc::new(Mutex::new(store));

    let worker_executor = Arc::new(RealWorkerExecutor::new(Arc::clone(&store_arc), cfg.clone()));
    let acceptance_runner = Arc::new(RealAcceptanceRunner::new(
        Arc::clone(&store_arc),
        cfg.clone(),
    ));
    let finalize_handler = Arc::new(GitFinalizeHandler::new(
        Arc::clone(&store_arc),
        cfg.clone(),
        Arc::clone(&acceptance_runner) as Arc<dyn AcceptanceRunner>,
    ));
    let health_checker = Arc::new(RealHealthChecker::with_store(
        cfg.clone(),
        Arc::clone(&store_arc),
    ));

    let scheduler = Arc::new(
        Scheduler::new(
            Arc::clone(&store_arc),
            cfg.clone(),
            worker_executor,
            acceptance_runner,
            finalize_handler,
            health_checker,
        )
        .with_git_management(true),
    );
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let from_utc = Utc::now() - TimeDelta::minutes(1);
    let shutdown = CancellationToken::new();
    let sched_bg = Arc::clone(&scheduler);
    let sched_shutdown = shutdown.clone();
    let bg_handle = tokio::spawn(async move {
        let _ = sched_bg.run(sched_shutdown).await;
    });

    let dispatch_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_ch7_e2e_1",
                    "result_node_ids": ["fix"],
                    "nodes": [
                        {
                            "node_id": "recon",
                            "brief": {
                                "schema_version": 1,
                                "repo_id": "orch-pilot",
                                "kind": "recon",
                                "access": "read",
                                "objective": "repro status bug in src/status/mod.rs",
                                "interaction_policy": "no_prompt"
                            }
                        },
                        {
                            "node_id": "fix",
                            "depends_on": ["recon"],
                            "brief": {
                                "schema_version": 1,
                                "repo_id": "orch-pilot",
                                "kind": "fix",
                                "access": "write",
                                "objective": "fix status_code to 200 across 3 files",
                                "allowed_globs": ["src/status/**"],
                                "checks": ["check_status"],
                                "upstream_artifacts": {
                                    "repro": "{{recon.report_path}}"
                                },
                                "interaction_policy": "no_prompt",
                                "second_review": "key_only"
                            }
                        },
                        {
                            "node_id": "review",
                            "review_of": "fix",
                            "brief": {
                                "schema_version": 1,
                                "repo_id": "orch-pilot",
                                "kind": "review",
                                "access": "read",
                                "objective": "explicit heterogeneous second review of fix",
                                "upstream_artifacts": {
                                    "diff": "{{fix.diff_path}}"
                                },
                                "interaction_policy": "no_prompt"
                            }
                        }
                    ]
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, d_val) = parse_tool_text(&dispatch_resp);
    assert!(!is_err, "dispatch_graph failed: {d_val}");
    let graph_id = d_val["graph_id"].as_str().unwrap().to_owned();
    let fix_task_id = d_val["node_task_ids"]["fix"].as_str().unwrap().to_owned();

    // Run real `orch.exe wait <graph_id>` concurrently until terminal ready (exit 0)
    let wait_spec = CommandSpec::new(
        env!("CARGO_BIN_EXE_orch"),
        vec![
            "wait".to_owned(),
            graph_id.clone(),
            "--config".to_owned(),
            cfg_path.to_string_lossy().into_owned(),
            "--timeout".to_owned(),
            "30".to_owned(),
        ],
        dir.path(),
    );
    let wait_out = run_command_in_job(wait_spec, Duration::from_secs(35), CancellationToken::new())
        .await
        .expect("spawn orch wait");
    if wait_out.exit_code != Some(0) {
        let tasks = scheduler
            .store()
            .lock()
            .unwrap()
            .list_graph_tasks(&graph_id)
            .unwrap_or_default();
        let gem_log_str = fs::read_to_string(&gem_log).unwrap_or_default();
        let codex_log_str = fs::read_to_string(&codex_log).unwrap_or_default();
        let mut art_dump = String::new();
        for t in &tasks {
            let t_dir = cfg.runtime.artifact_root.join(&t.id);
            if let Ok(entries) = fs::read_dir(&t_dir) {
                for e in entries.flatten() {
                    if let Ok(c) = fs::read_to_string(e.path()) {
                        art_dump.push_str(&format!("\n--- {} ---\n{}", e.path().display(), c));
                    }
                }
            }
        }
        let conn = rusqlite::Connection::open(&cfg.runtime.db_path).unwrap();
        let mut stmt = conn
            .prepare("SELECT event_type, payload_json FROM events ORDER BY seq DESC LIMIT 10")
            .unwrap();
        let evs: Vec<(String, String)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        panic!(
            "orch wait should exit 0 (ready): exit={:?}, stdout={}, stderr={}, tasks={tasks:?}, gem_log={gem_log_str}, codex_log={codex_log_str}, events={evs:?}, artifacts={art_dump}",
            wait_out.exit_code,
            String::from_utf8_lossy(&wait_out.stdout),
            String::from_utf8_lossy(&wait_out.stderr),
        );
    }

    // Verify shim call logs: recon + review only (no duplicate internal review!), no --acceptance/--cross-review
    let gem_calls_raw = fs::read_to_string(&gem_log).unwrap();
    let gem_calls: Vec<&str> = gem_calls_raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .collect();
    assert_eq!(
        gem_calls.len(),
        2,
        "expected exactly 2 gemlatch calls (recon + explicit review), got: {gem_calls_raw}"
    );
    assert!(gem_calls[0].contains("--template recon"));
    assert!(gem_calls[0].contains("--approval-timeout-sec 0"));
    assert!(gem_calls[1].contains("--template review"));
    assert!(gem_calls[1].contains("--approval-timeout-sec 0"));

    let codex_calls_raw = fs::read_to_string(&codex_log).unwrap();
    let codex_calls: Vec<&str> = codex_calls_raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .collect();
    assert_eq!(
        codex_calls.len(),
        2,
        "expected 2 codex calls (attempt 1 + exec resume), got: {codex_calls_raw}"
    );
    assert!(codex_calls[1].contains("exec resume"));

    // task_collect(<graph_id>) <= 3000 bytes, execution_state == "ready", decision_token present
    let collect_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "task_collect",
                "arguments": { "id": graph_id }
            }
        }))
        .await
        .unwrap();
    let raw_collect = collect_resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(
        raw_collect.len() <= RECEIPT_MAX_BYTES,
        "receipt exceeds {RECEIPT_MAX_BYTES} bytes: {}",
        raw_collect.len()
    );
    let collect_val: Value = serde_json::from_str(raw_collect).unwrap();
    assert_eq!(collect_val["execution_state"], "ready");
    let token = collect_val["decision_token"]
        .as_str()
        .expect("decision_token")
        .to_owned();

    // task_finalize(<graph_id>, merge, decision_token, cleanup="remove")
    let fin_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "task_finalize",
                "arguments": {
                    "request_id": "req_ch7_fin_1",
                    "id": graph_id,
                    "action": "merge",
                    "decision_token": token,
                    "cleanup": "remove"
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, fin_val) = parse_tool_text(&fin_resp);
    assert!(!is_err, "task_finalize failed: {fin_val}");
    assert_eq!(fin_val["finalize_state"], "merged");
    assert_eq!(fin_val["cleanup_state"], "removed");
    let new_oid = fin_val["new_oid"].as_str().unwrap();
    assert!(is_valid_oid(new_oid));
    assert_ne!(new_oid, initial_oid);

    // Verify integration ref contains all 3 files & main working tree is untouched
    let resolved_integ = resolve_oid(&repo_root, "refs/heads/orch/integration")
        .await
        .unwrap();
    assert_eq!(resolved_integ, new_oid);
    let tree_files = run_git_sync(
        &repo_root,
        &[
            "ls-tree",
            "-r",
            "--name-only",
            "refs/heads/orch/integration",
        ],
    );
    assert!(tree_files.contains("src/status/mod.rs"));
    assert!(tree_files.contains("src/status/helper.rs"));
    assert!(tree_files.contains("src/status/tests_helper.rs"));

    let main_status = run_git_sync(&repo_root, &["status", "--porcelain"]);
    assert!(main_status.is_empty(), "main worktree must remain clean");
    assert_eq!(
        fs::read_to_string(repo_root.join("src/status/mod.rs")).unwrap(),
        "pub fn status_code() -> i32 { 500 }\n"
    );

    let wt_dir = cfg.runtime.worktree_root.join(&fix_task_id);
    assert!(!wt_dir.exists(), "fix worktree must be removed");
    let branch_check = Command::new("git")
        .args([
            "show-ref",
            "--verify",
            &format!("refs/heads/orch/{fix_task_id}"),
        ])
        .current_dir(&repo_root)
        .output()
        .unwrap();
    assert!(
        !branch_check.status.success(),
        "orch/<task_id> branch must be deleted"
    );

    // ledger_report reconciliation
    let to_utc = Utc::now() + TimeDelta::minutes(1);
    let ledger_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "ledger_report",
                "arguments": {
                    "from_utc": from_utc.to_rfc3339(),
                    "to_utc": to_utc.to_rfc3339()
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, ledger_val) = parse_tool_text(&ledger_resp);
    assert!(!is_err, "ledger_report failed: {ledger_val}");
    assert!(
        ledger_val["execution_outcomes"]["ready"]
            .as_u64()
            .unwrap_or(0)
            >= 3,
        "expected >= 3 ready tasks: {ledger_val}"
    );
    assert_eq!(ledger_val["quality_repairs"]["total_repairs"], 1);
    assert_eq!(ledger_val["quality_repairs"]["tasks_with_repairs"], 1);
    assert_eq!(ledger_val["second_review_stats"]["passed"], 1);
    assert!(
        ledger_val["second_review_stats"]["explicit_reused"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );
    assert!(ledger_val["latency_ms"]["exec_p50_ms"].is_number());
    let total_entries = ledger_val["total_entries"].as_u64().unwrap();
    assert!(total_entries >= 4);
    assert_eq!(ledger_val["usage_coverage"]["total_attempts"], 4);
    assert_eq!(ledger_val["usage_coverage"]["attempts_with_usage"], 3);
    let expected_cov = 3.0 / 4.0;
    let actual_cov = ledger_val["usage_coverage"]["coverage_ratio"]
        .as_f64()
        .unwrap();
    assert!((actual_cov - expected_cov).abs() < 1e-9);
    assert_eq!(
        ledger_val["usage_coverage_ratio"],
        ledger_val["usage_coverage"]["coverage_ratio"]
    );
    assert_eq!(ledger_val["by_channel"]["sol"]["input_tokens_sum"], 250);
    assert_eq!(ledger_val["by_channel"]["sol"]["output_tokens_sum"], 70);
    assert_eq!(ledger_val["by_channel"]["hydrogen"]["input_tokens_sum"], 80);
    assert_eq!(
        ledger_val["by_channel"]["hydrogen"]["output_tokens_sum"],
        20
    );

    shutdown.cancel();
    let _ = bg_handle.await;
    unsafe {
        std::env::remove_var(env_name);
    }
}

#[tokio::test]
async fn ch7_402_fault_skips_review_wait_14_breaker_open_and_ledger() {
    let dir = tempdir().unwrap();
    let (repo_root, _) = init_ch7_sandbox_repo(dir.path());
    let (port, _health_thread) = spawn_health_server();
    let env_name = "ORCH_TEST_CH7_HYDRO_EP_2";
    unsafe {
        std::env::set_var(env_name, format!("http://127.0.0.1:{port}"));
    }

    // Codex shim: --version succeeds, exec returns 402
    let codex_ps1 = dir.path().join("codex_402.ps1");
    let codex_cmd = dir.path().join("codex.cmd");
    fs::write(
        &codex_ps1,
        r#"
$rawArgs = $env:CODEX_SHIM_ARGS
if ($rawArgs -match '--version') {
    Write-Output 'codex-cli 0.1.0'
    exit 0
}
Write-Output '{"type":"turn.failed","error":{"message":"402 Payment Required"}}'
exit 1
"#,
    )
    .unwrap();
    fs::write(
        &codex_cmd,
        format!(
            "@echo off\r\nset \"CODEX_SHIM_ARGS=%*\"\r\npowershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"{}\"\r\n",
            codex_ps1.display()
        ),
    )
    .unwrap();

    // GemLatch shim handles the recon node
    let gem_ps1 = dir.path().join("gemlatch_402.ps1");
    let gem_cmd = dir.path().join("gemlatch.cmd");
    let gem_log = dir.path().join("gemlatch_402.log");
    fs::write(
        &gem_ps1,
        format!(
            r#"
$rawArgs = $env:GEM_SHIM_ARGS
Add-Content -Path '{}' -Value $rawArgs
$reportPath = ''
for ($i = 0; $i -lt $args.Count; $i++) {{
    if ($args[$i] -eq '--report-path' -and ($i + 1) -lt $args.Count) {{ $reportPath = $args[$i + 1] }}
}}
[System.IO.File]::WriteAllText($reportPath, "Read-only diagnosis complete")
Write-Output '{{"task_id":"gl_diag","status":"completed","session_id":"hydro_diag_1","summary":"Read-only diagnosis complete"}}'
exit 0
"#,
            gem_log.to_string_lossy().replace('\'', "''")
        ),
    )
    .unwrap();
    fs::write(
        &gem_cmd,
        format!(
            "@echo off\r\nset \"GEM_SHIM_ARGS=%*\"\r\npowershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"{}\" %*\r\n",
            gem_ps1.display()
        ),
    )
    .unwrap();

    let cfg_path = dir.path().join("orch.toml");
    let toml_str = format!(
        r#"
schema_version = 1

[runtime]
db_path = "state/orch.sqlite3"
worktree_root = "state/worktrees"
artifact_root = "state/artifacts"
wait_interval_ms = 50
interaction_policy = "no_prompt"

[workers.hydrogen]
gemlatch_bin = '{}'
gateway_endpoint_env = "{env_name}"

[workers.sol]
codex_bin = '{}'
provider = "openai"
model = "gpt-5-codex"
credential_env = "ORCH_SOL_CREDENTIAL"

[repos.orch-pilot]
root = '{}'
target_ref = "refs/heads/orch/integration"
"#,
        gem_cmd.to_string_lossy().replace('\\', "\\\\"),
        codex_cmd.to_string_lossy().replace('\\', "\\\\"),
        repo_root.to_string_lossy().replace('\\', "\\\\"),
    );
    fs::write(&cfg_path, toml_str).unwrap();
    let cfg = Config::load(&cfg_path).unwrap();

    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    let store_arc = Arc::new(Mutex::new(store));

    let worker_executor = Arc::new(RealWorkerExecutor::new(Arc::clone(&store_arc), cfg.clone()));
    let acceptance_runner = Arc::new(RealAcceptanceRunner::new(
        Arc::clone(&store_arc),
        cfg.clone(),
    ));
    let finalize_handler = Arc::new(GitFinalizeHandler::new(
        Arc::clone(&store_arc),
        cfg.clone(),
        Arc::clone(&acceptance_runner) as Arc<dyn AcceptanceRunner>,
    ));
    let health_checker = Arc::new(RealHealthChecker::with_store(
        cfg.clone(),
        Arc::clone(&store_arc),
    ));

    let scheduler = Arc::new(
        Scheduler::new(
            Arc::clone(&store_arc),
            cfg.clone(),
            worker_executor,
            acceptance_runner,
            finalize_handler,
            health_checker,
        )
        .with_git_management(true),
    );
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let from_utc = Utc::now() - TimeDelta::minutes(1);
    let shutdown = CancellationToken::new();
    let sched_bg = Arc::clone(&scheduler);
    let sched_shutdown = shutdown.clone();
    let bg_handle = tokio::spawn(async move {
        let _ = sched_bg.run(sched_shutdown).await;
    });

    let dispatch_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_ch7_402_1",
                    "result_node_ids": ["fix"],
                    "nodes": [
                        {
                            "node_id": "recon",
                            "brief": {
                                "schema_version": 1,
                                "repo_id": "orch-pilot",
                                "kind": "recon",
                                "access": "read",
                                "objective": "repro status bug",
                                "interaction_policy": "no_prompt"
                            }
                        },
                        {
                            "node_id": "fix",
                            "depends_on": ["recon"],
                            "brief": {
                                "schema_version": 1,
                                "repo_id": "orch-pilot",
                                "kind": "fix",
                                "access": "write",
                                "objective": "fix status_code",
                                "allowed_globs": ["src/status/**"],
                                "upstream_artifacts": {
                                    "repro": "{{recon.report_path}}"
                                },
                                "interaction_policy": "no_prompt"
                            }
                        },
                        {
                            "node_id": "review",
                            "review_of": "fix",
                            "brief": {
                                "schema_version": 1,
                                "repo_id": "orch-pilot",
                                "kind": "review",
                                "access": "read",
                                "objective": "review fix",
                                "upstream_artifacts": {
                                    "diff": "{{fix.diff_path}}"
                                },
                                "interaction_policy": "no_prompt"
                            }
                        }
                    ]
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, d_val) = parse_tool_text(&dispatch_resp);
    assert!(!is_err, "dispatch_graph failed: {d_val}");
    let graph_id = d_val["graph_id"].as_str().unwrap().to_owned();
    let fix_id = d_val["node_task_ids"]["fix"].as_str().unwrap().to_owned();
    let review_id = d_val["node_task_ids"]["review"]
        .as_str()
        .unwrap()
        .to_owned();

    // Real orch.exe wait <graph_id> -> exit code 14 (infra_exhausted)
    let wait_spec = CommandSpec::new(
        env!("CARGO_BIN_EXE_orch"),
        vec![
            "wait".to_owned(),
            graph_id.clone(),
            "--config".to_owned(),
            cfg_path.to_string_lossy().into_owned(),
            "--timeout".to_owned(),
            "30".to_owned(),
        ],
        dir.path(),
    );
    let wait_out = run_command_in_job(wait_spec, Duration::from_secs(35), CancellationToken::new())
        .await
        .expect("spawn orch wait");
    assert_eq!(
        wait_out.exit_code,
        Some(14),
        "orch wait should exit 14 (infra_exhausted): stdout={}, stderr={}",
        String::from_utf8_lossy(&wait_out.stdout),
        String::from_utf8_lossy(&wait_out.stderr)
    );

    for id in [&graph_id, &fix_id] {
        let response = mcp
            .handle_request(&json!({
                "jsonrpc": "2.0",
                "id": 14,
                "method": "tools/call",
                "params": {
                    "name": "task_collect",
                    "arguments": {"id": id}
                }
            }))
            .await
            .unwrap();
        let (is_err, receipt) = parse_tool_text(&response);
        assert!(!is_err, "{receipt}");
        assert_eq!(receipt["execution_state"], "infra_exhausted");
        assert!(receipt["decision_token"].is_string());
    }

    let log = fs::read_to_string(cfg.runtime.db_path.with_file_name("events.jsonl")).unwrap();
    let events: BTreeMap<String, String> = log
        .lines()
        .map(|line| {
            let event: Value = serde_json::from_str(line).unwrap();
            (
                event["task_id"].as_str().unwrap().to_owned(),
                event["outcome"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(log.lines().count(), 3);
    assert_eq!(events.len(), 3);
    assert_eq!(events[&fix_id], "infra_exhausted");
    assert_eq!(events[&review_id], "skipped");

    {
        let st = store_arc.lock().unwrap();
        assert_eq!(
            st.get_task(&fix_id).unwrap().execution_state,
            ExecutionState::InfraExhausted
        );
        assert_eq!(
            st.get_task(&review_id).unwrap().execution_state,
            ExecutionState::Skipped
        );
    }

    let gem_calls_raw = fs::read_to_string(&gem_log).unwrap();
    let gem_calls: Vec<&str> = gem_calls_raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .collect();
    assert_eq!(
        gem_calls.len(),
        1,
        "expected one recon call: {gem_calls_raw}"
    );
    for call in gem_calls {
        assert!(call.contains("--template recon"));
        assert!(call.contains("--approval-timeout-sec 0"));
        assert!(!call.contains("--acceptance"));
        assert!(!call.contains("--cross-review"));
    }

    // channel_health reports Sol breaker open
    let health_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "channel_health",
                "arguments": {}
            }
        }))
        .await
        .unwrap();
    let (is_err, health_val) = parse_tool_text(&health_resp);
    assert!(!is_err, "channel_health failed: {health_val}");
    assert_eq!(health_val["channels"]["sol"]["breaker_state"], "open");

    // ledger_report reconciliation
    let to_utc = Utc::now() + TimeDelta::minutes(1);
    let ledger_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "ledger_report",
                "arguments": {
                    "from_utc": from_utc.to_rfc3339(),
                    "to_utc": to_utc.to_rfc3339()
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, ledger_val) = parse_tool_text(&ledger_resp);
    assert!(!is_err, "ledger_report failed: {ledger_val}");
    assert_eq!(ledger_val["failure_classes"]["payment_required_402"], 1);
    assert_eq!(ledger_val["downgrade_stats"]["downgraded_to_hydrogen"], 0);
    assert_eq!(ledger_val["execution_outcomes"]["ready"], 1);
    assert_eq!(ledger_val["execution_outcomes"]["infra_exhausted"], 1);
    assert_eq!(ledger_val["execution_outcomes"]["skipped"], 1);

    shutdown.cancel();
    let _ = bg_handle.await;
    unsafe {
        std::env::remove_var(env_name);
    }
}

#[tokio::test]
async fn mcp_tools_list_all_8_and_ledger_report_percentile_and_missing_usage_unit() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = Config::parse(&format!(
        r#"
schema_version = 1

[runtime]
db_path = "{}"
worktree_root = "{}"
artifact_root = "{}"

[workers.hydrogen]
gateway_endpoint_env = "ORCH_TEST_HYDROGEN_ENDPOINT"

[workers.sol]
model = "gpt-5-codex"
credential_env = "ORCH_TEST_SOL_KEY"

[repos.demo]
root = "{}"
target_ref = "refs/heads/main"
"#,
        dir.path()
            .join("orch.sqlite3")
            .to_string_lossy()
            .replace('\\', "/"),
        dir.path()
            .join("worktrees")
            .to_string_lossy()
            .replace('\\', "/"),
        dir.path()
            .join("artifacts")
            .to_string_lossy()
            .replace('\\', "/"),
        repo_root.to_string_lossy().replace('\\', "/"),
    ))
    .unwrap();

    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();

    // Deterministic nearest_rank_percentile unit assertions
    assert_eq!(nearest_rank_percentile(&[], 50), None);
    assert_eq!(nearest_rank_percentile(&[42], 50), Some(42));
    assert_eq!(nearest_rank_percentile(&[42], 95), Some(42));
    assert_eq!(nearest_rank_percentile(&[10, 20, 30, 40], 50), Some(20));
    assert_eq!(nearest_rank_percentile(&[10, 20, 30, 40], 95), Some(40));
    let one_to_hundred: Vec<u64> = (1..=100).collect();
    assert_eq!(nearest_rank_percentile(&one_to_hundred, 50), Some(50));
    assert_eq!(nearest_rank_percentile(&one_to_hundred, 95), Some(95));

    // Insert 4 tasks + attempts with known queue/exec latencies and missing usage on hydrogen
    let base = Utc::now();
    let defaults = cfg.runtime.task_defaults();
    let mut task_ids = Vec::new();
    for i in 0..4 {
        let brief = TaskBrief {
            schema_version: SCHEMA_VERSION,
            repo_id: Some("demo".to_owned()),
            repo_path: None,
            kind: if i < 2 { "fix" } else { "recon" }.to_owned(),
            access: if i < 2 { Access::Write } else { Access::Read },
            objective: format!("task {i}"),
            context_files: vec![],
            allowed_globs: if i < 2 {
                vec![format!("src/f{i}.rs")]
            } else {
                vec![]
            },
            forbidden_paths: vec![],
            checks: vec![],
            upstream_artifacts: BTreeMap::new(),
            attempt_timeout_s: Some(30),
            effort: None,
            task_deadline_s: Some(120),
            interaction_policy: Some(InteractionPolicy::NoPrompt),
            second_review: None,
            auto_merge: None,
            request_id: None,
        };
        let enq = store
            .enqueue_task_idempotent(
                "dispatch",
                &format!("req_u_{i}"),
                &brief,
                "0123456789abcdef0123456789abcdef01234567",
                defaults,
            )
            .unwrap();
        task_ids.push(enq.receipt.id);
    }

    // Set deterministic created_at / started_at / ended_at:
    // Queue latencies: 100ms, 200ms, 300ms, 400ms -> P50 = 200ms, P95 = 400ms
    // Exec latencies: 1000ms, 2000ms, 3000ms, 4000ms -> P50 = 2000ms, P95 = 4000ms
    let queue_ms = [100i64, 200, 300, 400];
    let exec_ms = [1000i64, 2000, 3000, 4000];
    for (idx, tid) in task_ids.iter().enumerate() {
        let created = base - TimeDelta::seconds(30);
        let started = created + TimeDelta::milliseconds(queue_ms[idx]);
        let ended = started + TimeDelta::milliseconds(exec_ms[idx]);
        let worker = if idx < 2 { "sol" } else { "hydrogen" };
        let att_id = format!("att_u_{idx}");
        let conn = rusqlite::Connection::open(&cfg.runtime.db_path).unwrap();
        conn.execute(
            "UPDATE tasks SET created_at = ?1, updated_at = ?2, execution_state = 'ready' WHERE id = ?3",
            rusqlite::params![created.to_rfc3339(), ended.to_rfc3339(), tid],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO attempts (id, task_id, attempt_no, stage, worker, deadline_at, status, started_at, ended_at)
             VALUES (?1, ?2, 1, 'execute', ?3, ?4, 'completed', ?5, ?6)",
            rusqlite::params![
                att_id,
                tid,
                worker,
                (base + TimeDelta::minutes(5)).to_rfc3339(),
                started.to_rfc3339(),
                ended.to_rfc3339()
            ],
        )
        .unwrap();

        // Sol has real usage; Hydrogen has NO usage (must remain null/None)
        let (in_tok, out_tok) = if idx < 2 {
            (Some(100), Some(25))
        } else {
            (None, None)
        };
        store
            .record_ledger_entry(&NewLedgerEntry {
                object_type: "task".to_owned(),
                object_id: tid.clone(),
                repo_id: "demo".to_owned(),
                occurred_at: ended,
                channel: worker.to_owned(),
                stage: "execute".to_owned(),
                outcome: "success".to_owned(),
                failure_class: None,
                duration_ms: exec_ms[idx] as u64,
                input_tokens: in_tok,
                cached_input_tokens: (idx == 0).then_some(40),
                output_tokens: out_tok,
                reasoning_tokens: (idx < 2).then_some(5),
                cost_usd: None,
            })
            .unwrap();
    }

    let store_arc = Arc::new(Mutex::new(store));
    let worker_executor = Arc::new(RealWorkerExecutor::new(Arc::clone(&store_arc), cfg.clone()));
    let acceptance_runner = Arc::new(RealAcceptanceRunner::new(
        Arc::clone(&store_arc),
        cfg.clone(),
    ));
    let finalize_handler = Arc::new(GitFinalizeHandler::new(
        Arc::clone(&store_arc),
        cfg.clone(),
        Arc::clone(&acceptance_runner) as Arc<dyn AcceptanceRunner>,
    ));
    let health_checker = Arc::new(RealHealthChecker::with_store(
        cfg.clone(),
        Arc::clone(&store_arc),
    ));
    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store_arc),
        cfg.clone(),
        worker_executor,
        acceptance_runner,
        finalize_handler,
        health_checker,
    ));
    let mcp = McpServer::new(scheduler);

    // 1. Verify all 8 MCP tools are enumerated with valid schemas
    let list_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
            "params": {}
        }))
        .await
        .unwrap();
    let tools = list_resp["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 8);
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        vec![
            "dispatch",
            "dispatch_graph",
            "task_status",
            "task_collect",
            "task_cancel",
            "task_finalize",
            "channel_health",
            "ledger_report",
        ]
    );
    for tool in tools {
        assert!(tool["inputSchema"].is_object());
    }

    // 2. Verify ledger_report deterministic percentiles & null token sums for missing usage
    let ledger_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "ledger_report",
                "arguments": {
                    "from_utc": (base - TimeDelta::minutes(5)).to_rfc3339(),
                    "to_utc": (base + TimeDelta::minutes(5)).to_rfc3339()
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, val) = parse_tool_text(&ledger_resp);
    assert!(!is_err, "ledger_report failed: {val}");
    assert_eq!(val["latency_ms"]["queue_p50_ms"], 200);
    assert_eq!(val["latency_ms"]["queue_p95_ms"], 400);
    assert_eq!(val["latency_ms"]["exec_p50_ms"], 2000);
    assert_eq!(val["latency_ms"]["exec_p95_ms"], 4000);
    assert_eq!(val["usage_coverage"]["total_attempts"], 4);
    assert_eq!(val["usage_coverage"]["attempts_with_usage"], 2);
    assert_eq!(val["usage_coverage"]["coverage_ratio"], 0.5);
    assert_eq!(val["usage_coverage_ratio"], 0.5);
    assert_eq!(val["by_channel"]["sol"]["input_tokens_sum"], 200);
    assert_eq!(val["by_channel"]["sol"]["output_tokens_sum"], 50);
    assert_eq!(val["by_channel"]["sol"]["total_cached_input_tokens"], 40);
    assert_eq!(val["by_channel"]["sol"]["total_reasoning_tokens"], 10);
    let coverage = &val["usage_coverage"];
    assert_eq!(coverage["attempts_with_complete_token_usage"], 1);
    assert_eq!(coverage["complete_token_coverage_ratio"], 0.25);
    assert_eq!(
        coverage["token_fields"]["cached_input_tokens"]["coverage_ratio"],
        0.25
    );
    assert_eq!(
        coverage["token_fields"]["reasoning_tokens"]["total_tokens"],
        10
    );
    assert!(val["by_channel"]["hydrogen"]["input_tokens_sum"].is_null());
    assert!(val["by_channel"]["hydrogen"]["output_tokens_sum"].is_null());
    assert_eq!(val["by_channel"]["hydrogen"]["known_usage_entries"], 0);
}

#[tokio::test]
async fn ledger_report_excludes_review_stage_from_downgrade_stats() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = Config::parse(&format!(
        r#"
schema_version = 1

[runtime]
db_path = "{}"
worktree_root = "{}"
artifact_root = "{}"

[workers.hydrogen]
gateway_endpoint_env = "ORCH_TEST_HYDROGEN_ENDPOINT"

[workers.sol]
model = "gpt-5-codex"
credential_env = "ORCH_TEST_SOL_KEY"

[repos.demo]
root = "{}"
target_ref = "refs/heads/main"
"#,
        dir.path()
            .join("orch.sqlite3")
            .to_string_lossy()
            .replace('\\', "/"),
        dir.path()
            .join("worktrees")
            .to_string_lossy()
            .replace('\\', "/"),
        dir.path()
            .join("artifacts")
            .to_string_lossy()
            .replace('\\', "/"),
        repo_root.to_string_lossy().replace('\\', "/"),
    ))
    .unwrap();

    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();

    let base = Utc::now();
    let defaults = cfg.runtime.task_defaults();
    let make_brief = |idx: usize| TaskBrief {
        schema_version: SCHEMA_VERSION,
        repo_id: Some("demo".to_owned()),
        repo_path: None,
        kind: "fix".to_owned(),
        access: Access::Write,
        objective: format!("downgrade filter test {idx}"),
        context_files: vec![],
        allowed_globs: vec![format!("src/d{idx}.rs")],
        forbidden_paths: vec![],
        checks: vec![],
        upstream_artifacts: BTreeMap::new(),
        attempt_timeout_s: Some(30),
        effort: None,
        task_deadline_s: Some(120),
        interaction_policy: Some(InteractionPolicy::NoPrompt),
        second_review: None,
        auto_merge: None,
        request_id: None,
    };

    let t_review = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_rev_only",
            &make_brief(1),
            "0123456789abcdef0123456789abcdef01234567",
            defaults,
        )
        .unwrap()
        .receipt
        .id;
    let t_degrade = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_real_degrade",
            &make_brief(2),
            "0123456789abcdef0123456789abcdef01234567",
            defaults,
        )
        .unwrap()
        .receipt
        .id;

    let conn = rusqlite::Connection::open(&cfg.runtime.db_path).unwrap();
    let started = (base - TimeDelta::seconds(10)).to_rfc3339();
    let ended = (base - TimeDelta::seconds(5)).to_rfc3339();
    let deadline = (base + TimeDelta::minutes(5)).to_rfc3339();

    // Task 1: Sol succeeds in execute, then internal Hydrogen second review runs in stage = 'review'.
    // Must NOT be counted as a downgrade.
    conn.execute(
        "INSERT INTO attempts (id, task_id, attempt_no, stage, worker, deadline_at, status, started_at, ended_at)
         VALUES ('att_r1', ?1, 1, 'execute', 'sol', ?2, 'completed', ?3, ?4)",
        rusqlite::params![t_review, deadline, started, ended],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO attempts (id, task_id, attempt_no, stage, worker, deadline_at, status, started_at, ended_at)
         VALUES ('att_r2', ?1, 2, 'review', 'hydrogen', ?2, 'completed', ?3, ?4)",
        rusqlite::params![t_review, deadline, started, ended],
    )
    .unwrap();

    // Task 2: Sol fails (e.g. 402) in execute, then Hydrogen executes in stage = 'execute'.
    // Must be counted as 1 real downgrade.
    conn.execute(
        "INSERT INTO attempts (id, task_id, attempt_no, stage, worker, deadline_at, status, started_at, ended_at)
         VALUES ('att_d1', ?1, 1, 'execute', 'sol', ?2, 'failed', ?3, ?4)",
        rusqlite::params![t_degrade, deadline, started, ended],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO attempts (id, task_id, attempt_no, stage, worker, deadline_at, status, started_at, ended_at)
         VALUES ('att_d2', ?1, 2, 'execute', 'hydrogen', ?2, 'completed', ?3, ?4)",
        rusqlite::params![t_degrade, deadline, started, ended],
    )
    .unwrap();

    // Verify with only Task 1 in range vs both tasks:
    let report = store
        .ledger_report(base - TimeDelta::minutes(5), base + TimeDelta::minutes(5))
        .unwrap();
    assert_eq!(report.downgrade_stats.sol_attempts, 2);
    assert_eq!(report.downgrade_stats.downgraded_to_hydrogen, 1);

    // Also verify a pure Sol + Hydrogen review task alone yields downgraded_to_hydrogen == 0
    conn.execute(
        "DELETE FROM attempts WHERE task_id = ?1",
        rusqlite::params![t_degrade],
    )
    .unwrap();
    let review_only_report = store
        .ledger_report(base - TimeDelta::minutes(5), base + TimeDelta::minutes(5))
        .unwrap();
    assert_eq!(review_only_report.downgrade_stats.sol_attempts, 1);
    assert_eq!(review_only_report.downgrade_stats.downgraded_to_hydrogen, 0);
}
