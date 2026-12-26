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

use chrono::Utc;
use serde_json::{json, Value};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

use orch_runtime::{
    acceptance::RealAcceptanceRunner,
    config::Config,
    domain::{
        Access, CleanupState, ExecutionState, FailureClass, FinalizeState, InteractionPolicy,
        Receipt, TaskBrief, Worker, RECEIPT_MAX_BYTES,
    },
    executors::{
        codex::{
            build_codex_args,
            parser::{parse_codex_output, CodexParseResult, MAX_JSONL_LINE_BYTES},
        },
        gemlatch::{
            build_gemlatch_args,
            receipt::{
                map_gemlatch_exit_code, parse_gemlatch_output, GemLatchExitMapping,
                GemLatchParsedOutcome,
            },
        },
        RealHealthChecker, RealWorkerExecutor,
    },
    git::{is_valid_oid, resolve_oid, GitFinalizeHandler},
    mcp::McpServer,
    platform::{run_command_in_job, CommandSpec},
    scheduler::{AcceptanceRunner, AttemptRequest, HealthChecker, Scheduler, WorkerUsage},
    store::{Store, TaskRecord},
};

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

fn init_sandbox_repo(dir: &Path) -> (PathBuf, String) {
    let repo_root = dir.join("repo");
    fs::create_dir_all(repo_root.join("src")).unwrap();
    run_git_sync(&repo_root, &["init", "-b", "main"]);
    fs::write(
        repo_root.join("src").join("lib.rs"),
        "pub fn add(a: i32, b: i32) -> i32 { a - b }\n",
    )
    .unwrap();
    run_git_sync(&repo_root, &["add", "-A"]);
    run_git_sync(&repo_root, &["commit", "-m", "initial buggy commit"]);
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

fn sample_task_record(access: Access, kind: &str, policy: Option<InteractionPolicy>) -> TaskRecord {
    let now = Utc::now();
    TaskRecord {
        id: "t_unit_01".to_owned(),
        repo_id: "orch-pilot".to_owned(),
        brief: TaskBrief {
            schema_version: 1,
            repo_id: Some("orch-pilot".to_owned()),
            repo_path: None,
            kind: kind.to_owned(),
            access,
            objective: "fix add bug".to_owned(),
            context_files: vec![],
            allowed_globs: if access == Access::Write {
                vec!["src/**".to_owned()]
            } else {
                vec![]
            },
            forbidden_paths: vec![],
            checks: vec![],
            upstream_artifacts: BTreeMap::new(),
            attempt_timeout_s: Some(30),
            effort: None,
            task_deadline_s: Some(120),
            interaction_policy: policy,
            second_review: None,
            auto_merge: None,
            request_id: None,
        },
        base_oid: "0123456789abcdef0123456789abcdef01234567".to_owned(),
        candidate_oid: None,
        execution_state: ExecutionState::Running,
        finalize_state: FinalizeState::Pending,
        cleanup_state: CleanupState::None,
        reason_code: "running".to_owned(),
        deadline_at: Some(now + chrono::TimeDelta::seconds(120)),
        graph_id: None,
        node_id: None,
        quality_repairs: 0,
        revision: 1,
        last_event_seq: 1,
        created_at: now,
        updated_at: now,
    }
}

#[test]
fn orch_example_toml_parses_and_matches_plan_defaults() {
    let cfg = Config::parse(include_str!("../orch.example.toml"))
        .expect("orch.example.toml must parse cleanly");
    assert_eq!(cfg.runtime.sol_max_parallel, 5);
    assert_eq!(cfg.workers.sol.provider, "openai");
    assert_eq!(cfg.workers.sol.model, "gpt-5-codex");
    assert_eq!(cfg.workers.sol.allowed_providers, vec!["openai"]);
    assert_eq!(cfg.workers.sol.allowed_models, vec!["gpt-5-codex"]);
    assert_eq!(cfg.workers.hydrogen.max_parallel, 1);
    assert!(cfg.workers.hydrogen.disable_gemlatch_acceptance_retry);
}

#[test]
fn codex_jsonl_parser_covers_success_faults_unknown_events_and_missing_terminal_evidence() {
    // 1. Success + usage + unknown event skipped
    let stdout = concat!(
        "{\"type\":\"thread.started\",\"thread_id\":\"thr_abc123\"}\n",
        "{\"type\":\"unknown.telemetry.v2\",\"nested\":{\"x\":1}}\n",
        "{\"type\":\"item.completed\",\"item\":{\"id\":\"i1\",\"type\":\"agent_message\",\"text\":\"Fixed sorting\"}}\n",
        "{\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":321,\"output_tokens\":89}}}\n",
        "{\"type\":\"turn.completed\",\"usage\":{\"input_tokens\":321,\"cached_input_tokens\":55,\"output_tokens\":89,\"reasoning_output_tokens\":9}}\n"
    );
    match parse_codex_output(stdout.as_bytes(), b"", Some(0), None) {
        CodexParseResult::Ok(out) => {
            assert_eq!(out.session_id, "thr_abc123");
            assert_eq!(out.summary, "Fixed sorting");
            assert_eq!(
                out.usage,
                Some(WorkerUsage {
                    input_tokens: Some(321),
                    cached_input_tokens: Some(55),
                    output_tokens: Some(89),
                    reasoning_tokens: Some(9),
                    cost_usd: None,
                })
            );
        }
        other => panic!("expected Ok, got {other:?}"),
    }

    // 2. Missing usage stays None (never fabricated)
    let no_usage_stdout = concat!(
        "{\"type\":\"thread.started\",\"thread_id\":\"thr_no_usage\"}\n",
        "{\"type\":\"turn.completed\"}\n"
    );
    match parse_codex_output(
        no_usage_stdout.as_bytes(),
        b"",
        Some(0),
        Some("done from file"),
    ) {
        CodexParseResult::Ok(out) => {
            assert_eq!(out.session_id, "thr_no_usage");
            assert_eq!(out.summary, "done from file");
            assert_eq!(out.usage, None);
        }
        other => panic!("expected Ok, got {other:?}"),
    }

    // 3. 402 payment required
    let err_402 = "{\"type\":\"turn.failed\",\"error\":{\"message\":\"HTTP 402 Payment Required: insufficient_quota\"}}\n";
    assert!(matches!(
        parse_codex_output(err_402.as_bytes(), b"", Some(1), None),
        CodexParseResult::Fault {
            failure_class: FailureClass::PaymentRequired402,
            ..
        }
    ));

    // The last provider error has priority over previous retries and unrelated stderr.
    for error in [
        json!({"code":"insufficient_quota"}),
        json!({"status":402, "message":"request refused"}),
        json!({"message":json!({"error":{"code":null,"message":"积分余额不足，请充值后重试","type":"invalid_request_error"}}).to_string()}),
        json!({"message":"可用额度已耗尽"}),
        json!({"code":"rate_limit_exceeded", "status":429,"message":"积分余额不足，请充值后重试"}),
        json!({"code":"insufficient_balance", "error":{"status":429}}),
    ] {
        let event = json!({"type":"turn.failed", "error":error});
        let stdout = format!("{{\"type\":\"error\",\"message\":\"HTTP 429\"}}\n{event}\n");
        assert!(
            matches!(
                parse_codex_output(
                    stdout.as_bytes(),
                    b"previous connection failed",
                    Some(1),
                    None
                ),
                CodexParseResult::Fault {
                    failure_class: FailureClass::PaymentRequired402,
                    ..
                }
            ),
            "{event}"
        );
    }
    let unrelated = br#"{"type":"turn.failed","error":{"code":"rate_limit_exceeded","message":"request 40205"}}"#;
    assert!(matches!(
        parse_codex_output(unrelated, b"", Some(1), None),
        CodexParseResult::Fault {
            failure_class: FailureClass::RateLimited429,
            ..
        }
    ));

    let unrelated = br#"{"type":"turn.failed","error":{"message":"request-id: req-402-example"}}"#;
    assert!(matches!(
        parse_codex_output(unrelated, b"", Some(1), None),
        CodexParseResult::Fault {
            failure_class: FailureClass::ExecutionError,
            ..
        }
    ));
    // 4. 429 rate limit with retry-after
    let err_429 = "{\"type\":\"error\",\"message\":\"429 Too Many Requests; retry-after: 45\"}\n";
    match parse_codex_output(err_429.as_bytes(), b"", Some(1), None) {
        CodexParseResult::Fault {
            failure_class: FailureClass::RateLimited429,
            retry_after_s: Some(45),
            ..
        } => {}
        other => panic!("expected RateLimited429(45), got {other:?}"),
    }

    // 5. Connection drop & timeout
    assert!(matches!(
        parse_codex_output(
            b"",
            b"unexpected EOF / connection reset by peer",
            Some(1),
            None
        ),
        CodexParseResult::Fault {
            failure_class: FailureClass::Disconnected,
            ..
        }
    ));
    assert!(matches!(
        parse_codex_output(b"", b"request timed out after 30s", Some(1), None),
        CodexParseResult::Fault {
            failure_class: FailureClass::Timeout,
            ..
        }
    ));

    // 6. Config/model/auth error
    assert!(matches!(
        parse_codex_output(b"", b"401 Unauthorized: invalid api key", Some(1), None),
        CodexParseResult::Fault {
            failure_class: FailureClass::ConfigOrModelError,
            ..
        }
    ));

    // 7. Exit 0 without terminal completion evidence -> ParseError
    let incomplete = "{\"type\":\"thread.started\",\"thread_id\":\"thr_incomplete\"}\n";
    assert!(matches!(
        parse_codex_output(incomplete.as_bytes(), b"", Some(0), None),
        CodexParseResult::Fault {
            failure_class: FailureClass::ParseError,
            ..
        }
    ));

    // 8. Overlong line bounded and safely skipped
    let overlong = format!(
        "{{\"type\":\"huge\",\"pad\":\"{}\"}}\n{{\"type\":\"thread.started\",\"thread_id\":\"thr_ok\"}}\n{{\"type\":\"turn.completed\"}}\n",
        "a".repeat(MAX_JSONL_LINE_BYTES + 128)
    );
    assert!(matches!(
        parse_codex_output(overlong.as_bytes(), b"", Some(0), None),
        CodexParseResult::Ok(_)
    ));
}

#[test]
fn gemlatch_14_exit_codes_and_arg_construction_match_contract() {
    let cases = [
        (0, GemLatchExitMapping::Completed),
        (2, GemLatchExitMapping::Fault(FailureClass::ExecutionError)),
        (3, GemLatchExitMapping::Fault(FailureClass::ApprovalBlocked)),
        (4, GemLatchExitMapping::Fault(FailureClass::ApprovalBlocked)),
        (5, GemLatchExitMapping::TimedOut),
        (6, GemLatchExitMapping::Canceled),
        (7, GemLatchExitMapping::Fault(FailureClass::ParseError)),
        (10, GemLatchExitMapping::Fault(FailureClass::Disconnected)),
        (
            11,
            GemLatchExitMapping::Fault(FailureClass::ConfigOrModelError),
        ),
        (12, GemLatchExitMapping::Fault(FailureClass::Disconnected)),
        (
            13,
            GemLatchExitMapping::Fault(FailureClass::ConfigOrModelError),
        ),
        (14, GemLatchExitMapping::Fault(FailureClass::ExecutionError)),
        (99, GemLatchExitMapping::Fault(FailureClass::ExecutionError)),
    ];
    for (code, expected) in cases {
        assert_eq!(map_gemlatch_exit_code(code), expected, "code={code}");
    }

    assert_eq!(
        parse_gemlatch_output(b"", b"", Some(5), None),
        GemLatchParsedOutcome::TimedOut
    );
    assert_eq!(
        parse_gemlatch_output(b"", b"", Some(6), None),
        GemLatchParsedOutcome::Canceled
    );
    assert!(matches!(
        parse_gemlatch_output(b"not json", b"", Some(0), None),
        GemLatchParsedOutcome::Fault {
            failure_class: FailureClass::ParseError,
            ..
        }
    ));

    let req = AttemptRequest {
        task: sample_task_record(Access::Write, "fix", Some(InteractionPolicy::NoPrompt)),
        attempt_no: 2,
        worker: Worker::Hydrogen,
        worktree_path: Some(PathBuf::from("wt")),
        upstream_artifact_paths: BTreeMap::new(),
        read_only_diagnosis: true,
        resume_session_id: None,
        repair_feedback: Some("Sol 402 fault".to_owned()),
        timeout_resume: false,
        timeout: Duration::from_secs(90),
        cancel: CancellationToken::new(),
    };
    let args = build_gemlatch_args(
        &req,
        Path::new("wt"),
        Path::new("brief.txt"),
        Path::new("report.md"),
        InteractionPolicy::NoPrompt,
    );
    assert!(args.windows(2).any(|w| w == ["--template", "recon"]));
    assert!(args
        .windows(2)
        .any(|w| w == ["--approval-timeout-sec", "0"]));
    assert!(args
        .windows(2)
        .any(|w| w == ["--max-acceptance-retries", "1"]));
    assert!(!args.iter().any(|a| a == "--acceptance"));
    assert!(!args.iter().any(|a| a == "--cross-review"));
    assert!(args.iter().any(|a| a == "--new-chat"));
    assert!(args.iter().any(|a| a == "--mention"));
    assert!(!args.iter().any(|a| a == "--continue"));
    assert!(!args.iter().any(|a| a == "--review-feedback"));

    let mut resume_req = req;
    resume_req.resume_session_id = Some("gl_sess_1".to_owned());
    let resume_args = build_gemlatch_args(
        &resume_req,
        Path::new("wt"),
        Path::new("brief.txt"),
        Path::new("report.md"),
        InteractionPolicy::NoPrompt,
    );
    assert!(resume_args.iter().any(|a| a == "--continue"));
    assert!(!resume_args.iter().any(|a| a == "--new-chat"));

    // Also verify Codex args construction for initial and resume
    let cfg = Config::parse(include_str!("../orch.example.toml")).unwrap();
    let codex_init_req = AttemptRequest {
        task: sample_task_record(Access::Write, "fix", None),
        attempt_no: 1,
        worker: Worker::Sol,
        worktree_path: Some(PathBuf::from("wt")),
        upstream_artifact_paths: BTreeMap::new(),
        read_only_diagnosis: false,
        resume_session_id: None,
        repair_feedback: None,
        timeout_resume: false,
        timeout: Duration::from_secs(60),
        cancel: CancellationToken::new(),
    };
    let init_args = build_codex_args(
        &codex_init_req,
        Path::new("wt"),
        Path::new("last.txt"),
        &cfg,
    )
    .unwrap();
    assert_eq!(init_args[0], "exec");
    assert!(init_args.windows(2).any(|w| w == ["-s", "workspace-write"]));
    assert!(init_args
        .windows(2)
        .any(|w| w == ["-m", cfg.workers.sol.model.as_str()]));
    assert!(init_args.windows(2).any(|w| {
        w == [
            "-c",
            &format!("model_provider={}", cfg.workers.sol.provider),
        ]
    }));
    assert!(init_args.windows(2).any(|w| {
        w == [
            "-c",
            &format!(
                "model_reasoning_effort={}",
                cfg.workers.sol.reasoning_effort
            ),
        ]
    }));
    assert_eq!(init_args.last().unwrap(), "-");

    let codex_resume_req = AttemptRequest {
        resume_session_id: Some("thr_res_1".to_owned()),
        ..codex_init_req.clone()
    };
    let resume_args = build_codex_args(
        &codex_resume_req,
        Path::new("wt"),
        Path::new("last.txt"),
        &cfg,
    )
    .unwrap();
    assert_eq!(&resume_args[..2], ["exec", "resume"]);
    assert_eq!(&resume_args[resume_args.len() - 2..], ["thr_res_1", "-"]);

    // Invalid session_id values must be rejected.
    for bad_sid in [
        "",
        "thr_1 & calc",
        "thr_1\r\necho",
        "../bad",
        &"x".repeat(129),
    ] {
        let bad_req = AttemptRequest {
            resume_session_id: Some(bad_sid.to_owned()),
            ..codex_init_req.clone()
        };
        assert!(
            build_codex_args(&bad_req, Path::new("wt"), Path::new("last.txt"), &cfg).is_err(),
            "expected invalid session_id to be rejected: {bad_sid:?}"
        );
    }

    // Custom allowlist passes model and provider into CLI args, and fails closed when violated.
    let mut bad_model_cfg = cfg.clone();
    bad_model_cfg.workers.sol.model = "unlisted-model".to_owned();
    assert!(matches!(
        build_codex_args(
            &codex_init_req,
            Path::new("wt"),
            Path::new("last.txt"),
            &bad_model_cfg
        ),
        Err((FailureClass::ConfigOrModelError, _))
    ));

    let mut bad_provider_cfg = cfg.clone();
    bad_provider_cfg.workers.sol.provider = "unlisted-provider".to_owned();
    assert!(matches!(
        build_codex_args(
            &codex_init_req,
            Path::new("wt"),
            Path::new("last.txt"),
            &bad_provider_cfg
        ),
        Err((FailureClass::ConfigOrModelError, _))
    ));

    let mut empty_allowlist_cfg = cfg.clone();
    empty_allowlist_cfg.workers.sol.allowed_models.clear();
    assert!(matches!(
        build_codex_args(
            &codex_init_req,
            Path::new("wt"),
            Path::new("last.txt"),
            &empty_allowlist_cfg
        ),
        Err((FailureClass::ConfigOrModelError, _))
    ));

    let mut unsafe_allowlist_cfg = cfg;
    unsafe_allowlist_cfg.workers.sol.allowed_models = vec!["gpt-5 codex".to_owned()];
    assert!(matches!(
        build_codex_args(
            &codex_init_req,
            Path::new("wt"),
            Path::new("last.txt"),
            &unsafe_allowlist_cfg
        ),
        Err((FailureClass::ConfigOrModelError, _))
    ));
}

#[tokio::test]
async fn real_health_checker_probes_sol_and_hydrogen_loopback() {
    let dir = tempdir().unwrap();
    let codex_cmd = dir.path().join("codex.cmd");
    fs::write(
        &codex_cmd,
        "@echo off\r\necho codex-cli 0.173.0\r\nexit /b 0\r\n",
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server_handle = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 256];
            let _ = stream.read(&mut buf);
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{\"status\":\"ok\",\"delegate\":true}");
        }
    });

    let env_name = "ORCH_TEST_HYDRO_HEALTH_PORT";
    unsafe {
        std::env::set_var(env_name, format!("http://127.0.0.1:{port}"));
    }

    let cfg_path = dir.path().join("orch.toml");
    let toml_str = format!(
        r#"
schema_version = 1
[workers.hydrogen]
gateway_endpoint_env = "{env_name}"
gemlatch_bin = 'codex.cmd'
[workers.sol]
codex_bin = '{}'
provider = "openai"
model = "gpt-5-codex"
credential_env = "ORCH_SOL_CREDENTIAL"
[repos.orch-pilot]
root = '{}'
target_ref = "refs/heads/orch/integration"
"#,
        codex_cmd.to_string_lossy().replace('\\', "\\\\"),
        dir.path()
            .join("repo")
            .to_string_lossy()
            .replace('\\', "\\\\")
    );
    fs::write(&cfg_path, toml_str).unwrap();
    let cfg = Config::load(&cfg_path).unwrap();
    let checker = RealHealthChecker::new(cfg);

    let sol_status = checker.check(Worker::Sol).await;
    assert!(
        sol_status.available,
        "sol should be available: {sol_status:?}"
    );

    let hydro_status = checker.check(Worker::Hydrogen).await;
    assert!(
        hydro_status.available,
        "hydrogen should be available: {hydro_status:?}"
    );

    let _ = server_handle.join();
    unsafe {
        std::env::remove_var(env_name);
    }
}

#[tokio::test]
async fn e2e_sandbox_git_quality_repair_wait_collect_and_atomic_merge_cleanup() {
    let dir = tempdir().unwrap();
    let (repo_root, initial_oid) = init_sandbox_repo(dir.path());

    // Write a Codex .cmd + .ps1 shim:
    // Attempt 1 (exec): writes buggy code (a * b) -> fails acceptance check
    // Attempt 2 (exec resume): verifies failure feedback on stdin, writes fixed code (a + b) -> passes
    let shim_ps1 = dir.path().join("codex_shim.ps1");
    let shim_cmd = dir.path().join("codex.cmd");
    let args_log = dir.path().join("codex_calls.log");
    fs::write(
        &shim_ps1,
        format!(
            r#"
$stdinText = [Console]::In.ReadToEnd()
$rawArgs = $env:SHIM_ARGS
Add-Content -Path '{}' -Value "$rawArgs || STDIN: $($stdinText -replace "`r|`n", ' ')"
$libPath = Join-Path (Get-Location) 'src\lib.rs'
if ($rawArgs -match 'exec resume') {{
    if (-not ($stdinText -match 'check_add failed')) {{
        Write-Error 'missing repair feedback on resume stdin'
        exit 1
    }}
    [System.IO.File]::WriteAllText($libPath, "pub fn add(a: i32, b: i32) -> i32 {{ a + b }}`n")
    Write-Output '{{"type":"thread.started","thread_id":"thr_e2e_1"}}'
    Write-Output '{{"type":"item.completed","item":{{"id":"m1","type":"agent_message","text":"Fixed add implementation"}}}}'
    Write-Output '{{"type":"turn.completed","usage":{{"input_tokens":150,"output_tokens":45}}}}'
}} else {{
    [System.IO.File]::WriteAllText($libPath, "pub fn add(a: i32, b: i32) -> i32 {{ a * b }}`n")
    Write-Output '{{"type":"thread.started","thread_id":"thr_e2e_1"}}'
    Write-Output '{{"type":"item.completed","item":{{"id":"m1","type":"agent_message","text":"First attempt"}}}}'
    Write-Output '{{"type":"turn.completed","usage":{{"input_tokens":100,"output_tokens":30}}}}'
}}
exit 0
"#,
            args_log.to_string_lossy().replace('\'', "''")
        ),
    )
    .unwrap();
    fs::write(
        &shim_cmd,
        format!(
            "@echo off\r\nset \"SHIM_ARGS=%*\"\r\npowershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"{}\"\r\n",
            shim_ps1.display()
        ),
    )
    .unwrap();

    // Acceptance check script: verifies `a + b` is present in src/lib.rs
    let check_ps1 = dir.path().join("check_add.ps1");
    fs::write(
        &check_ps1,
        r#"
$content = Get-Content -Raw 'src\lib.rs'
if ($content -match 'a \+ b') { exit 0 }
Write-Error 'check_add failed: expected a + b'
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

[workers.hydrogen]
gateway_endpoint_env = "ORCH_GEMLATCH_LOCAL_ENDPOINT"

[workers.sol]
codex_bin = '{}'
provider = "openai"
model = "gpt-5-codex"
credential_env = "ORCH_SOL_CREDENTIAL"

[repos.orch-pilot]
root = '{}'
target_ref = "refs/heads/orch/integration"

[repos.orch-pilot.checks]
check_add = ["powershell", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", '{}']
"#,
        shim_cmd.to_string_lossy().replace('\\', "\\\\"),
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
    let health_checker = Arc::new(RealHealthChecker::new(cfg.clone()));

    let scheduler = Arc::new(
        Scheduler::new(
            store_arc,
            cfg.clone(),
            worker_executor,
            acceptance_runner,
            finalize_handler,
            health_checker,
        )
        .with_git_management(true),
    );
    let mcp = McpServer::new(Arc::clone(&scheduler));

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
                "name": "dispatch",
                "arguments": {
                    "request_id": "req_e2e_1",
                    "brief": {
                        "schema_version": 1,
                        "repo_id": "orch-pilot",
                        "kind": "fix",
                        "access": "write",
                        "objective": "fix add to return a + b",
                        "allowed_globs": ["src/**"],
                        "checks": ["check_add"]
                    }
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, d_val) = parse_tool_text(&dispatch_resp);
    assert!(!is_err, "dispatch failed: {d_val}");
    let task_id = d_val["task_id"].as_str().unwrap().to_owned();

    // Run real `orch.exe wait`
    let wait_spec = CommandSpec::new(
        env!("CARGO_BIN_EXE_orch"),
        vec![
            "wait".to_owned(),
            task_id.clone(),
            "--config".to_owned(),
            cfg_path.to_string_lossy().into_owned(),
            "--timeout".to_owned(),
            "20".to_owned(),
        ],
        dir.path(),
    );
    let wait_out = run_command_in_job(wait_spec, Duration::from_secs(25), CancellationToken::new())
        .await
        .expect("spawn orch wait");
    if wait_out.exit_code != Some(0) {
        let task_snap = scheduler.store().lock().unwrap().get_task(&task_id).ok();
        let art_dir = cfg.runtime.artifact_root.join(&task_id);
        let mut logs = String::new();
        if let Ok(entries) = fs::read_dir(&art_dir) {
            for e in entries.flatten() {
                if let Ok(c) = fs::read_to_string(e.path()) {
                    logs.push_str(&format!("\n--- {} ---\n{}", e.path().display(), c));
                }
            }
        }
        panic!(
            "orch wait should exit 0 (ready): exit={:?}, stdout={}, stderr={}, task_snap={:?}, artifacts={logs}",
            wait_out.exit_code,
            String::from_utf8_lossy(&wait_out.stdout),
            String::from_utf8_lossy(&wait_out.stderr),
            task_snap
        );
    }

    // Collect bounded receipt
    let collect_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "task_collect",
                "arguments": { "id": task_id }
            }
        }))
        .await
        .unwrap();
    let raw_text = collect_resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(raw_text.len() <= RECEIPT_MAX_BYTES);
    let receipt: Receipt = serde_json::from_str(raw_text).unwrap();
    assert_eq!(receipt.execution_state, ExecutionState::Ready);
    assert_eq!(receipt.quality_repairs, Some(1));
    assert!(receipt.artifacts.contains_key("diff"));
    assert!(receipt.artifacts.contains_key("report"));
    assert!(receipt.artifacts.contains_key("transcript"));
    let token = receipt.decision_token.expect("decision_token");

    // Finalize (merge + remove)
    let fin_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "task_finalize",
                "arguments": {
                    "request_id": "req_fin_e2e_1",
                    "id": task_id,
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

    // Verify Git repository state
    let resolved_integ = resolve_oid(&repo_root, "refs/heads/orch/integration")
        .await
        .unwrap();
    assert_eq!(resolved_integ, new_oid);

    let log = fs::read_to_string(cfg.runtime.db_path.with_file_name("events.jsonl")).unwrap();
    assert_eq!(log.lines().count(), 1);
    let event: Value = serde_json::from_str(&log).unwrap();
    assert_eq!(event["task_id"], task_id);
    assert_eq!(event["effort"], "high");
    assert_eq!(event["outcome"], "ready");
    assert_eq!(
        event["checks"],
        serde_json::to_value(&receipt.checks).unwrap()
    );

    let main_status = run_git_sync(&repo_root, &["status", "--porcelain"]);
    assert!(main_status.is_empty(), "main worktree must remain clean");

    let wt_dir = cfg.runtime.worktree_root.join(&task_id);
    assert!(!wt_dir.exists(), "task worktree must be removed");

    let branch_check = Command::new("git")
        .args([
            "show-ref",
            "--verify",
            &format!("refs/heads/orch/{task_id}"),
        ])
        .current_dir(&repo_root)
        .output()
        .unwrap();
    assert!(
        !branch_check.status.success(),
        "orch/<task_id> branch must be deleted"
    );

    shutdown.cancel();
    let _ = bg_handle.await;
}

#[tokio::test]
async fn codex_wall_timeout_resumes_same_session_once_and_keeps_partial_usage() {
    let dir = tempdir().unwrap();
    let (repo_root, _) = init_sandbox_repo(dir.path());

    let codex_ps1 = dir.path().join("codex_timeout.ps1");
    let codex_cmd = dir.path().join("codex.cmd");
    let codex_log = dir.path().join("codex_args.log");
    let resume_prompt = dir.path().join("resume_prompt.txt");
    fs::write(
        &codex_ps1,
        format!(
            r#"
$rawArgs = $env:CODEX_SHIM_ARGS
Add-Content -LiteralPath '{}' -Value $rawArgs
$prompt = [Console]::In.ReadToEnd()
if ($rawArgs -match '\bresume\b') {{
    [System.IO.File]::WriteAllText('{}', $prompt)
    if (!(Test-Path -LiteralPath 'src/partial.txt')) {{ exit 7 }}
}} else {{
    Set-Content -LiteralPath 'src/partial.txt' -Value 'worktree progress'
}}
[Console]::WriteLine('{{"type":"thread.started","thread_id":"sess_wall_1"}}')
[Console]::WriteLine(('x' * 1100000))
[Console]::WriteLine('{{"type":"response.completed","response":{{"usage":{{"input_tokens":10,"input_tokens_details":{{"cached_tokens":4}},"output_tokens":6,"output_tokens_details":{{"reasoning_tokens":2}}}}}}}}')
[Console]::Write('{{"type":"item.started"')
[Console]::Out.Flush()
Start-Sleep -Seconds 60
"#,
            codex_log.to_string_lossy().replace('\'', "''"),
            resume_prompt.to_string_lossy().replace('\'', "''"),
        ),
    )
    .unwrap();
    fs::write(
        &codex_cmd,
        format!(
            "@echo off\r\nset \"CODEX_SHIM_ARGS=%*\"\r\npowershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"{}\"\r\n",
            codex_ps1.display(),
        ),
    )
    .unwrap();

    // GemLatch shim records args and returns compact JSON
    let gem_ps1 = dir.path().join("gemlatch_shim.ps1");
    let gem_cmd = dir.path().join("gemlatch.cmd");
    let gem_args_log = dir.path().join("gemlatch_args.log");
    fs::write(
        &gem_ps1,
        format!(
            r#"
$joined = $args -join ' '
[System.IO.File]::WriteAllText('{}', $joined)
Write-Output '{{"task_id":"gl_1","status":"completed","session_id":"hydro_diag_1","summary":"Read-only diagnosis: add returns a - b instead of a + b"}}'
exit 0
"#,
            gem_args_log.to_string_lossy().replace('\'', "''")
        ),
    )
    .unwrap();
    fs::write(
        &gem_cmd,
        format!(
            "@echo off\r\npowershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"{}\" %*\r\n",
            gem_ps1.display()
        ),
    )
    .unwrap();

    // Loopback /health server so RealHealthChecker marks Hydrogen available
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let _health_thread = std::thread::spawn(move || {
        while let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 256];
            let _ = stream.read(&mut buf);
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{\"status\":\"ok\",\"delegate\":true}");
        }
    });
    let env_name = "ORCH_TEST_HYDRO_E2E2_ENDPOINT";
    unsafe {
        std::env::set_var(env_name, format!("http://127.0.0.1:{port}"));
    }

    let cfg_path = dir.path().join("orch.toml");
    let toml_str = format!(
        r#"
schema_version = 1

[runtime]
db_path = "state/orch.sqlite3"
worktree_root = "state/worktrees"
artifact_root = "state/artifacts"
wait_interval_ms = 50
wall_timeout_s = 3
idle_timeout_s = 15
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
    let health_checker = Arc::new(RealHealthChecker::new(cfg.clone()));

    let scheduler = Arc::new(
        Scheduler::new(
            store_arc,
            cfg.clone(),
            worker_executor,
            acceptance_runner,
            finalize_handler,
            health_checker,
        )
        .with_git_management(true),
    );
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let from_utc = Utc::now() - chrono::TimeDelta::minutes(1);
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
                "name": "dispatch",
                "arguments": {
                    "request_id": "req_e2e_wall_timeout",
                    "brief": {
                        "schema_version": 1,
                        "repo_id": "orch-pilot",
                        "kind": "fix",
                        "access": "write",
                        "objective": "fix add bug with unique task objective",
                        "effort": "medium",
                        "allowed_globs": ["src/**"],
                        "interaction_policy": "no_prompt"
                    }
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, d_val) = parse_tool_text(&dispatch_resp);
    assert!(!is_err, "dispatch failed: {d_val}");
    let task_id = d_val["task_id"].as_str().unwrap().to_owned();

    let wait_spec = CommandSpec::new(
        env!("CARGO_BIN_EXE_orch"),
        vec![
            "wait".to_owned(),
            task_id.clone(),
            "--config".to_owned(),
            cfg_path.to_string_lossy().into_owned(),
            "--timeout".to_owned(),
            "20".to_owned(),
        ],
        dir.path(),
    );
    let wait_out = run_command_in_job(wait_spec, Duration::from_secs(25), CancellationToken::new())
        .await
        .expect("spawn orch wait");
    assert_eq!(
        wait_out.exit_code,
        Some(14),
        "orch wait should exit 14 (infra_exhausted): stdout={}, stderr={}",
        String::from_utf8_lossy(&wait_out.stdout),
        String::from_utf8_lossy(&wait_out.stderr)
    );

    let wait_json: Value = serde_json::from_slice(&wait_out.stdout).unwrap();
    assert_eq!(wait_json["execution_state"], "infra_exhausted");
    assert_eq!(wait_json["reason_code"], "timeout");
    assert!(!gem_args_log.exists());
    let calls = fs::read_to_string(&codex_log).unwrap();
    let calls: Vec<_> = calls.lines().collect();
    assert_eq!(calls.len(), 2);
    assert!(calls[0].starts_with("exec --json"));
    assert!(calls[1].starts_with("exec resume --json"));
    assert!(calls[1].ends_with(" sess_wall_1 -"));
    assert!(calls
        .iter()
        .all(|call| call.contains("model_reasoning_effort=medium")));
    let prompt = fs::read_to_string(resume_prompt).unwrap();
    assert!(prompt.contains("wall timeout"));
    assert!(prompt.contains("fix add bug with unique task objective"));
    assert!(!prompt.contains("Acceptance verification failed"));

    let log_path = cfg.runtime.db_path.with_file_name("events.jsonl");
    // The scheduler flushes after the terminal transaction commits.
    let events = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(log) = fs::read_to_string(&log_path) {
                if log.ends_with('\n') {
                    break log;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(events.lines().count(), 1);
    assert!(!events.contains("unique task objective"));
    let event: Value = serde_json::from_str(events.trim_end()).unwrap();
    assert_eq!(event["task_id"], task_id);
    assert_eq!(event["repo_id"], "orch-pilot");
    assert_eq!(event["kind"], "fix");
    assert_eq!(event["worker"], "sol");
    assert_eq!(event["effort"], "medium");
    assert!(event["duration_ms"].as_u64().unwrap() >= 5000);
    assert_eq!(event["outcome"], "infra_exhausted");
    assert_eq!(event["checks"], json!({}));
    assert_eq!(
        event["usage"],
        json!({
            "input_tokens": 20, "cached_input_tokens": 8, "output_tokens": 12, "reasoning_tokens": 4
        })
    );

    let to_utc = Utc::now() + chrono::TimeDelta::minutes(1);
    let ledger_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 2,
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
    assert_eq!(ledger_val["failure_classes"]["timeout"], 2);
    assert_eq!(ledger_val["by_channel"]["sol"]["failed"], 2);
    assert_eq!(
        ledger_val["usage_coverage"]["attempts_with_complete_token_usage"],
        2
    );
    assert_eq!(ledger_val["execution_outcomes"]["infra_exhausted"], 1);
    assert!(ledger_val["by_channel"].get("hydrogen").is_none());

    shutdown.cancel();
    let _ = bg_handle.await;
    unsafe {
        std::env::remove_var(env_name);
    }
}

#[cfg(windows)]
#[tokio::test]
async fn long_codex_output_keeps_terminal_diagnosis_and_redacted_tail() {
    use orch_runtime::scheduler::{MockAcceptanceRunner, MockFinalizeHandler, MockHealthChecker};
    let dir = tempdir().unwrap();
    let shim = dir.path().join("long_output.cmd");
    let script = dir.path().join("long_output.ps1");
    fs::write(
        &script,
        concat!(
            "\u{feff}",
            r#"
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
[Console]::WriteLine('{"type":"thread.started","thread_id":"session_long"}')
1..1300 | ForEach-Object { [Console]::WriteLine(('x' * 1024)) }
[Console]::Error.WriteLine('stderr start')
[Console]::Error.WriteLine(('y' * 94000))
[Console]::Error.WriteLine('stderr end ' + $env:SystemRoot)
[Console]::WriteLine('{"type":"turn.failed","error":{"message":"积分余额不足，请充值后重试"}}')
exit 1
"#
        ),
    )
    .unwrap();
    fs::write(&shim, format!("@echo off\r\npowershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"{}\"\r\n",script.display())).unwrap();
    let mut cfg = Config::parse(include_str!("../orch.example.toml")).unwrap();
    cfg.runtime.db_path = dir.path().join("orch.sqlite3");
    cfg.runtime.artifact_root = dir.path().join("artifacts");
    cfg.repos.get_mut("orch-pilot").unwrap().root = dir.path().to_owned();
    cfg.workers.sol.codex_bin = shim;
    cfg.workers.sol.credential_env = "SystemRoot".into();
    let mut db = Store::open(&cfg.runtime.db_path).unwrap();
    db.sync_repos(&cfg).unwrap();
    let task = sample_task_record(Access::Write, "fix", None);
    let id = db
        .enqueue_task_idempotent(
            "dispatch",
            "long_output",
            &task.brief,
            &task.base_oid,
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    let store = Arc::new(Mutex::new(db));
    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store),
        cfg.clone(),
        Arc::new(RealWorkerExecutor::new(Arc::clone(&store), cfg.clone())),
        Arc::new(MockAcceptanceRunner::default()),
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    assert!(scheduler.run_once().await.unwrap());
    let db = store.lock().unwrap();
    let evidence = |kind| {
        let artifact = db.get_latest_task_artifact(&id, kind).unwrap().unwrap();
        fs::read_to_string(cfg.runtime.artifact_root.join(artifact.rel_path)).unwrap()
    };
    let log = evidence("transcript");
    assert!(log.len() <= 65536);
    for word in [
        "session_long",
        "truncated",
        "余额不足",
        "stderr start",
        "stderr end [REDACTED]",
    ] {
        assert!(log.contains(word), "missing {word}");
    }
    assert!(!log.contains(&std::env::var("SystemRoot").unwrap()));
    let error: Value = serde_json::from_str(&evidence("terminal_error")).unwrap();
    assert_eq!(error["failure_class"], "payment_required_402");
    assert_eq!(error["exit_code"], 1);
    assert!(!error.to_string().contains("余额"));
    assert_eq!(
        db.get_task(&id).unwrap().reason_code,
        "payment_required_402"
    );
}

#[cfg(windows)]
#[tokio::test]
async fn canceled_codex_exports_after_partial_usage_is_committed() {
    use orch_runtime::scheduler::{
        AttemptOutcome, BoxFuture, MockAcceptanceRunner, MockFinalizeHandler, MockHealthChecker,
        WorkerExecutor,
    };

    struct GatedWorker {
        inner: RealWorkerExecutor,
        finished: CancellationToken,
        release: CancellationToken,
    }

    impl WorkerExecutor for GatedWorker {
        fn execute<'a>(&'a self, req: AttemptRequest) -> BoxFuture<'a, AttemptOutcome> {
            Box::pin(async move {
                let outcome = self.inner.execute(req).await;
                self.finished.cancel();
                self.release.cancelled().await;
                outcome
            })
        }
    }

    let dir = tempdir().unwrap();
    let marker = dir.path().join("usage-emitted");
    let script = dir.path().join("codex_cancel.ps1");
    let shim = dir.path().join("codex.cmd");
    fs::write(
        &script,
        format!(
            r#"
[Console]::WriteLine('{{"type":"thread.started","thread_id":"session_before_cancel"}}')
[Console]::WriteLine('{{"type":"response.completed","response":{{"usage":{{"input_tokens":32,"cached_input_tokens":13,"output_tokens":9,"reasoning_tokens":4}}}}}}')
[Console]::Write('{{"type":"unfinished"')
[Console]::Out.Flush()
[System.IO.File]::WriteAllText('{}', 'ready')
Start-Sleep -Seconds 60
"#,
            marker.to_string_lossy().replace('\'', "''"),
        ),
    )
    .unwrap();
    fs::write(
        &shim,
        format!(
            "@echo off\r\npowershell -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"{}\"\r\n",
            script.display(),
        ),
    )
    .unwrap();

    let mut cfg = Config::parse(include_str!("../orch.example.toml")).unwrap();
    cfg.runtime.db_path = dir.path().join("orch.sqlite3");
    cfg.runtime.artifact_root = dir.path().join("artifacts");
    cfg.repos.get_mut("orch-pilot").unwrap().root = dir.path().to_owned();
    cfg.workers.sol.codex_bin = shim;
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    let task = sample_task_record(Access::Write, "fix", None);
    let task_id = store
        .enqueue_task_idempotent(
            "dispatch",
            "cancel_partial_usage",
            &task.brief,
            &task.base_oid,
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    let db_path = cfg.runtime.db_path.clone();
    let log_path = db_path.with_file_name("events.jsonl");
    let store = Arc::new(Mutex::new(store));
    let finished = CancellationToken::new();
    let release = CancellationToken::new();
    let worker = GatedWorker {
        inner: RealWorkerExecutor::new(Arc::clone(&store), cfg.clone()),
        finished: finished.clone(),
        release: release.clone(),
    };
    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store),
        cfg,
        Arc::new(worker),
        Arc::new(MockAcceptanceRunner::default()),
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    let running_scheduler = Arc::clone(&scheduler);
    let runner = tokio::spawn(async move { running_scheduler.run_once().await.unwrap() });

    tokio::time::timeout(Duration::from_secs(10), async {
        while !marker.is_file() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Codex shim emitted usage");
    assert_eq!(
        scheduler.cancel_task(&task_id, None).unwrap(),
        (true, ExecutionState::Canceled)
    );
    tokio::time::timeout(Duration::from_secs(5), finished.cancelled())
        .await
        .expect("cancel killed the Codex process promptly");
    assert!(
        !log_path.exists(),
        "the active attempt still owns its final usage"
    );

    release.cancel();
    assert!(runner.await.unwrap());
    scheduler.recover_on_startup().unwrap();
    let log = fs::read_to_string(log_path).unwrap();
    assert_eq!(log.lines().count(), 1);
    let event: Value = serde_json::from_str(&log).unwrap();
    assert_eq!(event["task_id"], task_id);
    assert_eq!(event["outcome"], "canceled");
    assert_eq!(
        event["usage"],
        json!({"input_tokens": 32, "cached_input_tokens": 13, "output_tokens": 9, "reasoning_tokens": 4})
    );
    let duration = event["duration_ms"].as_u64().unwrap();
    assert!(duration > 0);

    let store = store.lock().unwrap();
    let now = Utc::now();
    let report = store
        .ledger_report(
            now - chrono::TimeDelta::minutes(1),
            now + chrono::TimeDelta::minutes(1),
        )
        .unwrap();
    assert_eq!(report.by_channel["sol"].total_duration_ms, duration);
    assert_eq!(report.usage_coverage.total_attempts, 1);
    assert_eq!(
        report.usage_coverage.complete_token_coverage_ratio,
        Some(1.0)
    );
    assert!(store
        .get_latest_task_artifact(&task_id, "transcript")
        .unwrap()
        .is_some());
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let (status, session): (String, String) = conn
        .query_row(
            "SELECT status, session_id FROM attempts WHERE task_id = ?1",
            [&task_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(status, "canceled");
    assert_eq!(session, "session_before_cancel");
}

#[cfg(windows)]
#[tokio::test]
async fn cmd_batch_spaced_path_and_metacharacters_prevent_injection() {
    let dir = tempdir().unwrap();
    let spaced_dir = dir.path().join("spaced dir");
    fs::create_dir_all(&spaced_dir).unwrap();
    let pwned_marker = dir.path().join("pwned.txt");
    let batch_path = spaced_dir.join("echo_args.cmd");
    fs::write(
        &batch_path,
        "@echo off\r\necho 1=%1\r\necho 2=%2\r\necho 3=%3\r\necho 4=%4\r\n",
    )
    .unwrap();

    let args = vec![
        format!("a&echo pwned>{}", pwned_marker.display()),
        "b|echo piped".to_owned(),
        "c^d".to_owned(),
        "%OS%".to_owned(),
    ];
    let spec = CommandSpec::new_cmd_batch(&batch_path, args, dir.path());
    let out = run_command_in_job(spec, Duration::from_secs(10), CancellationToken::new())
        .await
        .expect("run spaced .cmd");
    assert!(
        out.success(),
        "cmd failed: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!pwned_marker.exists(), "command injection must not occur");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("2=\"b|echo piped\""),
        "stdout was: {stdout}"
    );
    assert!(stdout.contains("3=\"c^d\""), "stdout was: {stdout}");
    assert!(
        !stdout.contains("Windows_NT"),
        "env var %OS% must not expand: {stdout}"
    );

    // CR/LF in batch args must be rejected.
    let bad_spec =
        CommandSpec::new_cmd_batch(&batch_path, vec!["ok\necho bad".to_owned()], dir.path());
    assert!(
        run_command_in_job(bad_spec, Duration::from_secs(5), CancellationToken::new())
            .await
            .is_err()
    );
}
