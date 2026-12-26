#![cfg(windows)]

mod common;

use std::{
    cell::RefCell,
    fs,
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, ChildStdout, Command, Output, Stdio},
    sync::OnceLock,
    thread,
    time::{Duration, Instant},
};

use common::TestScheduler;
use orch_runtime::{
    config::Config,
    domain::{CleanupState, ExecutionState, FinalizeAction, GraphSpec, TaskBrief},
    git::INTEGRATION_REF,
    store::{NewFinalizationRecord, Store},
};
use serde_json::{json, Value};
use tempfile::{tempdir, TempDir};
use uuid::Uuid;

const ORCH: &str = env!("CARGO_BIN_EXE_orch");

fn git(repo: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

struct Fixture {
    dir: TempDir,
    repo: PathBuf,
    config: PathBuf,
    db: PathBuf,
    owner: RefCell<Option<TestScheduler>>,
    resident_owner: RefCell<Option<Child>>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Some(mut child) = self.resident_owner.get_mut().take() {
            if child.try_wait().ok().flatten().is_none() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        self.owner.get_mut().take();
        if thread::panicking() {
            if let Ok(entries) = fs::read_dir(self.dir.path().join("artifacts")) {
                for entry in entries.flatten() {
                    if let Ok(log) =
                        fs::read_to_string(entry.path().join("codex_transcript_attempt_1.log"))
                    {
                        eprintln!("{log}");
                    }
                }
            }
        }
    }
}

impl Fixture {
    fn new(registered: bool) -> Self {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let repo = root.join("repo");
        fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-b", "main"]);
        git(&repo, &["config", "user.name", "Orch Test"]);
        git(
            &repo,
            &["config", "user.email", "orch-test@example.invalid"],
        );
        fs::write(repo.join("work.txt"), "baseline\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-m", "baseline"]);
        if registered {
            git(&repo, &["branch", "orch/integration"]);
        }

        let worker = root.join("fake-codex.cmd");
        fs::write(&worker, "@echo off\r\nif \"%~1\"==\"--version\" (echo codex-cli 0.0.1&exit /b 0)\r\npowershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"%~dp0fake-codex.ps1\"\r\n").unwrap();
        fs::write(
            root.join("fake-codex.ps1"),
            r#"
$ErrorActionPreference = 'Stop'
if ($env:ORCH_PHASE2_WORKER_GATE) {
    [IO.File]::WriteAllText("$env:ORCH_PHASE2_WORKER_GATE.started", 'ready')
    while (!(Test-Path -LiteralPath $env:ORCH_PHASE2_WORKER_GATE)) { Start-Sleep -Milliseconds 30 }
}
if ($env:ORCH_PHASE2_BAD_WHITESPACE) {
    [IO.File]::AppendAllText((Join-Path $PWD 'work.txt'), "bad whitespace  `n")
    git add -- work.txt
    if ($LASTEXITCODE) { exit 2 }
    git commit -qm 'committed whitespace'
    if ($LASTEXITCODE) { exit 3 }
} else {
    $file = if ($env:ORCH_PHASE2_WORKER_FILE) { $env:ORCH_PHASE2_WORKER_FILE } else { 'work.txt' }
    [IO.File]::AppendAllText((Join-Path $PWD $file), "change`n")
}
'{"type":"thread.started","thread_id":"a03eb554-9b24-4fc9-afad-8946c6d02830"}'
'{"type":"item.completed","item":{"id":"i1","type":"agent_message","text":"Done"}}'
'{"type":"turn.completed","usage":{"input_tokens":1,"output_tokens":1}}'
"#,
        )
        .unwrap();

        let checker = root.join("check.ps1");
        fs::write(&checker, r#"
if ($env:ORCH_PHASE2_FINALIZE_GATE -and $PWD.Path -match '\\_integ_') {
    [IO.File]::WriteAllText("$env:ORCH_PHASE2_FINALIZE_GATE.started", 'ready')
    while (!(Test-Path -LiteralPath $env:ORCH_PHASE2_FINALIZE_GATE)) { Start-Sleep -Milliseconds 30 }
}
if (!(Test-Path -LiteralPath 'work.txt')) { exit 1 }
Write-Output 'ORCH_TESTS_PASSED=1'
"#).unwrap();
        let config = root.join("orch.toml");
        let repos = if registered {
            registered_policy(&repo, &checker)
        } else {
            String::new()
        };
        fs::write(
            &config,
            format!(
                r#"
schema_version = 1
[runtime]
db_path = 'phase2.sqlite'
worktree_root = 'worktrees'
artifact_root = 'artifacts'
wait_interval_ms = 25
attempt_timeout_s = 25
task_deadline_s = 60
idle_timeout_s = 25
wall_timeout_s = 25
validator_timeout_s = 20
quality_repair_limit = 0
second_review = "off"
path_conflict_policy = "reject"
[workers.hydrogen]
gateway_endpoint_env = "ORCH_PHASE2_UNUSED_GATEWAY"
[workers.sol]
codex_bin = '{}'
model = "gpt-5-codex"
credential_env = "ORCH_PHASE2_UNUSED_CREDENTIAL"
{repos}
"#,
                worker.display()
            ),
        )
        .unwrap();
        let db = root.join("phase2.sqlite");
        Self {
            dir,
            repo,
            config,
            db,
            owner: RefCell::new(None),
            resident_owner: RefCell::new(None),
        }
    }

    fn manifest(&self, name: &str, value: Value) -> PathBuf {
        let name = self.dir.path().join(name);
        fs::write(&name, value.to_string()).unwrap();
        name
    }

    fn command(&self, cmd: &str) -> Command {
        self.command_at(cmd, &self.config)
    }

    fn command_at(&self, cmd: &str, config: &Path) -> Command {
        let mut command = Command::new(ORCH);
        command.arg(cmd).arg("--config").arg(config);
        command
    }

    fn run(&self, flag: &str, manifest: &Path, request: Uuid) -> Command {
        let mut cmd = self.command("run");
        cmd.arg(flag)
            .arg(manifest)
            .arg("--request-id")
            .arg(request.to_string());
        cmd
    }

    fn start_test_scheduler(&self, environment: &Command) {
        let mut owner = self.owner.borrow_mut();
        assert!(owner.is_none());
        *owner = Some(TestScheduler::start(&self.config, &self.db, environment));
    }

    fn ensure_test_scheduler(&self, environment: &Command) {
        if self
            .resident_owner
            .borrow_mut()
            .as_mut()
            .is_some_and(|child| child.try_wait().unwrap().is_none())
        {
            return;
        }
        if !detachment_available() && self.owner.borrow().is_none() {
            // Exercise the client against a deliberately contained test owner
            // when this test process is already in a non-breakaway job.
            self.start_test_scheduler(environment);
        }
    }

    fn start_resident_scheduler(&self, environment: &Command) {
        assert!(self.resident_owner.borrow().is_none());
        assert!(self.owner.borrow().is_none());
        let mut command = self.command("scheduler");
        command
            .arg("--resident")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for (name, value) in environment.get_envs() {
            if let Some(value) = value {
                command.env(name, value);
            } else {
                command.env_remove(name);
            }
        }
        let child = command.spawn().unwrap();
        *self.resident_owner.borrow_mut() = Some(child);
        let store = wait_for_store_ready(&self.db);
        wait_until(|| {
            let mut owner = self.resident_owner.borrow_mut();
            let child = owner.as_mut().expect("resident owner was just started");
            assert!(
                child.try_wait().unwrap().is_none(),
                "resident scheduler exited"
            );
            store
                .get_heartbeat()
                .unwrap()
                .is_some_and(|heartbeat| heartbeat.status == "running")
        });
    }

    fn output(&self, command: &mut Command) -> Output {
        self.ensure_test_scheduler(command);
        command.output().unwrap()
    }

    fn spawn(&self, command: &mut Command) -> Child {
        self.ensure_test_scheduler(command);
        command.spawn().unwrap()
    }

    fn collect(&self, id: &str, seconds: &str) -> Output {
        self.command("wait")
            .arg(id)
            .args(["--collect", "--timeout", seconds])
            .output()
            .unwrap()
    }

    fn wait_stopped(&self) {
        let store = Store::open_readonly(&self.db).unwrap();
        wait_until(|| {
            store
                .get_heartbeat()
                .unwrap()
                .is_some_and(|hb| hb.status == "stopped")
        });
        self.owner.borrow_mut().take();
    }

    fn assert_task_worktree(&self, id: &str, exists: bool) {
        assert_eq!(self.dir.path().join("worktrees").join(id).exists(), exists);
        let branches = git(&self.repo, &["branch", "--list", &format!("orch/{id}")]);
        assert_eq!(!branches.is_empty(), exists);
    }

    fn linked_worktree(&self, name: &str) -> PathBuf {
        let linked = self.dir.path().join(name);
        git(
            &self.repo,
            &["worktree", "add", "--detach", linked.to_str().unwrap()],
        );
        linked
    }
}

fn registered_policy(repo: &Path, checker: &Path) -> String {
    format!(
        r#"
[repos.demo]
root = '{}'
target_ref = "{INTEGRATION_REF}"
forbidden_paths = ["private/**"]
[repos.demo.checks]
local = ["powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", '{}']
"#,
        repo.display(),
        checker.display()
    )
}

fn detachment_available() -> bool {
    static AVAILABLE: OnceLock<bool> = OnceLock::new();
    *AVAILABLE.get_or_init(|| {
        let probe = Fixture::new(false);
        let output = probe.command("serve").output().unwrap();
        if output.status.success() {
            probe.wait_stopped();
            true
        } else {
            assert_eq!(output.status.code(), Some(22));
            assert!(String::from_utf8_lossy(&output.stderr).contains("unsupported_host_job"));
            false
        }
    })
}

fn brief(repo: Option<&str>, checks: &[&str]) -> Value {
    let mut brief = json!({
        "schema_version": 1, "kind": "build", "access": "write",
        "objective": "Update the fixture file.",
        "allowed_globs": ["work.txt"], "checks": checks,
    });
    if let Some(repo) = repo {
        brief["repo_id"] = json!(repo);
    }
    brief
}

fn wait_until(mut condition: impl FnMut() -> bool) {
    let started = Instant::now();
    while !condition() {
        assert!(
            started.elapsed() < Duration::from_secs(35),
            "condition timed out"
        );
        thread::sleep(Duration::from_millis(30));
    }
}

fn wait_for_store_ready(db: &Path) -> Store {
    let mut ready_store = None;
    wait_until(|| {
        if !db.exists() {
            return false;
        }
        match Store::open_readonly(db) {
            Ok(store) => match store.get_heartbeat().map(|_| ()) {
                Ok(()) => {
                    ready_store = Some(store);
                    true
                }
                Err(_) => false,
            },
            Err(_) => false,
        }
    });
    ready_store.expect("store became ready")
}

fn with_child_console<T>(child_id: u32, action: impl FnOnce() -> T) -> T {
    use windows_sys::Win32::System::Console::{AttachConsole, FreeConsole, ATTACH_PARENT_PROCESS};

    unsafe {
        let restore_parent = FreeConsole() != 0;
        let attach_started = Instant::now();
        let attached = loop {
            if AttachConsole(child_id) != 0 {
                break true;
            }
            if attach_started.elapsed() >= Duration::from_secs(5) {
                break false;
            }
            thread::sleep(Duration::from_millis(20));
        };
        if !attached {
            if restore_parent {
                let _ = AttachConsole(ATTACH_PARENT_PROCESS);
            }
            panic!("failed to attach to child console");
        }

        let result = action();
        assert_ne!(FreeConsole(), 0, "failed to detach from child console");
        if restore_parent {
            assert_ne!(
                AttachConsole(ATTACH_PARENT_PROCESS),
                0,
                "failed to restore the parent console"
            );
        }
        result
    }
}

fn hide_child_console(child: &Child) {
    use windows_sys::Win32::{
        System::Console::GetConsoleWindow,
        UI::WindowsAndMessaging::{ShowWindow, SW_HIDE},
    };

    with_child_console(child.id(), || unsafe {
        let console = GetConsoleWindow();
        if !console.is_null() {
            let _ = ShowWindow(console, SW_HIDE);
        }
    });
}

#[test]
fn resident_scheduler_stays_online_until_ctrl_c_and_default_idles_out() {
    use std::os::windows::process::CommandExt;

    use windows_sys::Win32::System::Console::{
        GenerateConsoleCtrlEvent, SetConsoleCtrlHandler, CTRL_C_EVENT,
    };

    const CREATE_NEW_CONSOLE: u32 = 0x0000_0010;

    fn wait_for_running(db: &Path, child: &mut Child) {
        let store = wait_for_store_ready(db);
        wait_until(|| {
            assert!(
                child.try_wait().unwrap().is_none(),
                "scheduler exited early"
            );
            store
                .get_heartbeat()
                .unwrap()
                .is_some_and(|heartbeat| heartbeat.status == "running")
        });
    }

    fn wait_for_exit(child: &mut Child) -> std::process::ExitStatus {
        let started = Instant::now();
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                return status;
            }
            assert!(
                started.elapsed() < Duration::from_secs(15),
                "scheduler did not exit"
            );
            thread::sleep(Duration::from_millis(30));
        }
    }

    fn send_ctrl_c(child: &mut Child) -> std::process::ExitStatus {
        unsafe {
            with_child_console(child.id(), || {
                assert_ne!(
                    SetConsoleCtrlHandler(None, 1),
                    0,
                    "ignore Ctrl+C after attaching to the isolated scheduler console"
                );
                assert_ne!(
                    GenerateConsoleCtrlEvent(CTRL_C_EVENT, 0),
                    0,
                    "failed to send Ctrl+C to scheduler console"
                );
                let status = wait_for_exit(child);
                let restored_handler = SetConsoleCtrlHandler(None, 0) != 0;
                assert!(
                    restored_handler,
                    "failed to restore the test Ctrl+C handler"
                );
                status
            })
        }
    }

    let fx = Fixture::new(true);
    let mut default_scheduler = fx.command("scheduler").spawn().unwrap();
    let started = Instant::now();
    wait_for_running(&fx.db, &mut default_scheduler);
    assert!(
        wait_for_exit(&mut default_scheduler).success(),
        "default scheduler should exit successfully after its idle timeout"
    );
    assert!(
        started.elapsed() >= Duration::from_secs(4),
        "default scheduler exited before the five-second idle window"
    );
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "default scheduler did not honor its five-second idle timeout"
    );

    let mut resident = fx
        .command("scheduler")
        .arg("--resident")
        .creation_flags(CREATE_NEW_CONSOLE)
        .spawn()
        .unwrap();
    hide_child_console(&resident);
    wait_for_running(&fx.db, &mut resident);
    thread::sleep(Duration::from_millis(5500));
    assert!(
        resident.try_wait().unwrap().is_none(),
        "resident scheduler idled out"
    );
    let store = Store::open_readonly(&fx.db).unwrap();
    assert_eq!(
        store.get_heartbeat().unwrap().unwrap().status,
        "running",
        "resident scheduler should keep its heartbeat alive"
    );

    assert!(
        send_ctrl_c(&mut resident).success(),
        "resident scheduler should shut down successfully after Ctrl+C"
    );
    assert_eq!(
        store.get_heartbeat().unwrap().unwrap().status,
        "stopped",
        "resident scheduler should publish its stopped heartbeat after Ctrl+C"
    );
}

fn read_line(stdout: &mut impl BufRead) -> String {
    let mut line = String::new();
    assert_ne!(
        stdout.read_line(&mut line).unwrap(),
        0,
        "expected a JSONL line"
    );
    line
}

fn parse_receipt(output: &Output, code: i32) -> Value {
    assert_eq!(
        output.status.code(),
        Some(code),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stdout.len() <= 3000);
    serde_json::from_slice(&output.stdout).unwrap()
}

fn parse_run(output: &Output, code: i32, id_key: &str) -> (String, Value) {
    assert_eq!(
        output.status.code(),
        Some(code),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    let lines: Vec<_> = stdout.split_inclusive('\n').collect();
    assert_eq!(lines.len(), 2, "{stdout}");
    let queued: Value = serde_json::from_str(lines[0]).unwrap();
    let id = queued[id_key].as_str().unwrap();
    assert_eq!(queued, json!({(id_key): id, "status": "queued"}));
    assert!(lines[1].len() <= 3000);
    (id.to_owned(), serde_json::from_str(lines[1]).unwrap())
}

fn assert_cli_rejected(output: &Output, code: &str) {
    assert_eq!(output.status.code(), Some(22), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let stderr = std::str::from_utf8(&output.stderr).unwrap();
    let error: Value = serde_json::from_str(stderr.lines().last().unwrap()).unwrap();
    assert_eq!(error["error"], code, "{stderr}");
}

fn graph_manifest(repo_id: &str) -> Value {
    json!({
        "schema_version": 1, "repo_id": repo_id, "result_node_ids": ["result"],
        "nodes": [{"node_id":"result", "brief":brief(Some(repo_id), &[])}],
    })
}

struct Mcp {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Mcp {
    fn start(fixture: &Fixture) -> Self {
        let mut child = fixture.spawn(
            fixture
                .command("serve")
                .arg("--stdio")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped()),
        );
        let input = child.stdin.take().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let mut mcp = Self {
            child,
            input,
            output,
        };
        let init = mcp.rpc("initialize", json!({}));
        assert_eq!(init["result"]["serverInfo"]["name"], "orch-runtime");
        mcp
    }

    fn rpc(&mut self, method: &str, params: Value) -> Value {
        writeln!(
            self.input,
            "{}",
            json!({"jsonrpc":"2.0","id":1,"method":method,"params":params})
        )
        .unwrap();
        self.input.flush().unwrap();
        serde_json::from_str(&read_line(&mut self.output)).unwrap()
    }

    fn tool(&mut self, name: &str, arguments: Value) -> (bool, String) {
        let resp = self.rpc("tools/call", json!({"name": name, "arguments": arguments}));
        let result = &resp["result"];
        (
            result["isError"].as_bool().unwrap(),
            result["content"][0]["text"].as_str().unwrap().to_owned(),
        )
    }

    fn dispatch(&mut self, brief: Value) -> String {
        let (error, response) = self.tool(
            "dispatch",
            json!({"request_id": Uuid::new_v4().to_string(), "brief": brief}),
        );
        assert!(!error, "{response}");
        serde_json::from_str::<Value>(&response).unwrap()["task_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn submit(&mut self, graph: bool, request_id: &str, mut payload: Value) -> (bool, Value) {
        let (tool, arguments) = if graph {
            payload["request_id"] = json!(request_id);
            ("dispatch_graph", payload)
        } else {
            (
                "dispatch",
                json!({"request_id": request_id, "brief": payload}),
            )
        };
        let (error, response) = self.tool(tool, arguments);
        (error, serde_json::from_str(&response).unwrap())
    }

    fn finalize(&mut self, id: &str, action: &str, token: &Value) -> (bool, Value) {
        let (error, response) = self.tool(
            "task_finalize",
            json!({
                "id": id, "request_id": Uuid::new_v4().to_string(),
                "action": action, "cleanup": "remove", "decision_token": token
            }),
        );
        (error, serde_json::from_str(&response).unwrap())
    }

    fn close(self) {
        let Self {
            mut child,
            input,
            output: _,
        } = self;
        drop(input);
        assert!(child.wait().unwrap().success());
    }
}

fn run_gated_auto_merge(drift: bool) {
    let fx = Fixture::new(true);
    let integration = git(&fx.repo, &["rev-parse", INTEGRATION_REF]);
    fs::write(fx.repo.join("upstream.txt"), "main update\n").unwrap();
    git(&fx.repo, &["add", "upstream.txt"]);
    git(&fx.repo, &["commit", "-m", "advance main fixture"]);
    let main = git(&fx.repo, &["rev-parse", "HEAD"]);
    assert_ne!(integration, main);

    let brief_file = fx.manifest("brief.json", brief(Some("demo"), &["local"]));
    let request = Uuid::new_v4();
    let busy_worker = fx.dir.path().join("release-worker");
    let busy_check = fx.dir.path().join("release-check");
    fx.start_resident_scheduler(
        fx.command("scheduler")
            .env("ORCH_PHASE2_WORKER_GATE", &busy_worker)
            .env("ORCH_PHASE2_FINALIZE_GATE", &busy_check),
    );
    let mut run = fx
        .run("--brief-file", &brief_file, request)
        .arg("--auto-merge-low-risk")
        .env("ORCH_PHASE2_WORKER_GATE", &busy_worker)
        .env("ORCH_PHASE2_FINALIZE_GATE", &busy_check)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(run.stdout.take().unwrap());
    let queued: Value = serde_json::from_str(&read_line(&mut stdout)).unwrap();
    let id = queued["task_id"].as_str().unwrap();
    assert_eq!(queued, json!({"task_id": id, "status": "queued"}));
    wait_until(|| busy_worker.with_extension("started").exists());
    assert!(!busy_worker.exists());
    assert!(run.try_wait().unwrap().is_none());
    run.kill().unwrap();
    run.wait().unwrap();
    assert_eq!(stdout.read_line(&mut String::new()).unwrap(), 0);
    assert_eq!(
        parse_receipt(&fx.collect(id, "0"), 20)["error"],
        "wait_timeout"
    );

    let mut mcp = Mcp::start(&fx);
    let (is_error, status) = mcp.tool("task_status", json!({"id": id}));
    assert!(!is_error, "{status}");
    fs::write(busy_worker, []).unwrap();
    wait_until(|| busy_check.with_extension("started").exists());
    let (error, collecting) = mcp.tool("task_collect", json!({"id": id}));
    assert!(error, "{collecting}");
    assert_eq!(
        serde_json::from_str::<Value>(&collecting).unwrap()["error"],
        "not_ready"
    );
    assert_eq!(
        parse_receipt(&fx.collect(id, "0"), 20)["error"],
        "wait_timeout"
    );

    let drifted = drift.then(|| {
        let tree = git(&fx.repo, &["rev-parse", "HEAD^{tree}"]);
        let oid = git(
            &fx.repo,
            &[
                "commit-tree",
                &tree,
                "-p",
                &main,
                "-m",
                "external integration",
            ],
        );
        git(&fx.repo, &["update-ref", INTEGRATION_REF, &oid, &main]);
        oid
    });
    fs::write(busy_check, []).unwrap();
    let wait = fx.collect(id, "30");
    let receipt = parse_receipt(&wait, 0);
    let (_, mcp_receipt) = mcp.tool("task_collect", json!({"id": id}));
    assert_eq!(
        String::from_utf8_lossy(&wait.stdout).trim_end(),
        mcp_receipt
    );
    assert_eq!(receipt["baseline_status"], "fast_forwarded");
    assert!(receipt["decision_token"]
        .as_str()
        .unwrap()
        .starts_with("dec_"));
    assert_eq!(git(&fx.repo, &["rev-parse", "HEAD"]), main);
    let updated = git(&fx.repo, &["rev-parse", INTEGRATION_REF]);
    if let Some(drifted) = &drifted {
        assert_eq!(&updated, drifted);
        assert_eq!(receipt["auto_merge_block_reason"], "target_ref_drifted");
        assert_eq!(receipt["finalize_state"], "pending");
        fx.assert_task_worktree(id, true);
    } else {
        assert_eq!(receipt["auto_merged"], true);
        assert_eq!(receipt["commit_sha"], updated);
        assert_eq!(receipt["diff_stat"]["added"], 1);
        assert_eq!(receipt["cleanup_state"], "removed");
        fx.assert_task_worktree(id, false);
    }

    let replay = fx.output(
        fx.run("--brief-file", &brief_file, request)
            .arg("--auto-merge-low-risk"),
    );
    let (replay_id, replay_receipt) = parse_run(&replay, 0, "task_id");
    assert_eq!(replay_id, id);
    assert_eq!(replay_receipt, receipt);
    let conflict = fx.output(&mut fx.run("--brief-file", &brief_file, request));
    assert_eq!(conflict.status.code(), Some(22));
    assert!(conflict.stdout.is_empty());
    assert!(String::from_utf8_lossy(&conflict.stderr).contains("idempotency_conflict"));

    if let Some(drifted) = drifted {
        let initial_token = &receipt["decision_token"];
        let tree = git(&fx.repo, &["rev-parse", "HEAD^{tree}"]);
        let next = git(
            &fx.repo,
            &["commit-tree", &tree, "-p", &drifted, "-m", "another update"],
        );
        git(&fx.repo, &["update-ref", INTEGRATION_REF, &next, &drifted]);
        let (error, stale) = mcp.finalize(id, "merge", initial_token);
        assert!(error);
        assert_eq!(stale["error"], "target_ref_drifted");
        fx.assert_task_worktree(id, true);

        git(&fx.repo, &["update-ref", "-d", INTEGRATION_REF, &next]);
        let (error, missing) = mcp.tool("task_collect", json!({"id": id}));
        assert!(error);
        assert_eq!(
            serde_json::from_str::<Value>(&missing).unwrap()["error"],
            "target_ref_unresolved"
        );
        assert_eq!(
            Store::open_readonly(&fx.db)
                .unwrap()
                .get_decision_token(id)
                .unwrap()
                .unwrap()
                .0,
            *initial_token,
        );
        git(&fx.repo, &["update-ref", INTEGRATION_REF, &next]);
        let refreshed = parse_receipt(&fx.collect(id, "0"), 0);
        assert_ne!(refreshed["decision_token"], *initial_token);
        let (error, expired) = mcp.finalize(id, "merge", initial_token);
        assert!(error);
        assert_eq!(expired["error"], "invalid_decision_token");

        let (error, merged) = mcp.finalize(id, "merge", &refreshed["decision_token"]);
        assert!(!error, "{merged}");
        let integrated = git(&fx.repo, &["rev-parse", INTEGRATION_REF]);
        assert_eq!(merged["new_oid"], integrated);
        assert_eq!(
            git(&fx.repo, &["rev-parse", &format!("{integrated}^")]),
            next
        );
        assert_eq!(
            git(&fx.repo, &["show", &format!("{INTEGRATION_REF}:work.txt")]),
            "baseline\nchange"
        );
        fx.assert_task_worktree(id, false);
        let receipt = parse_receipt(&fx.collect(id, "0"), 0);
        assert_eq!(receipt["finalize_state"], "merged");
        assert_eq!(receipt["auto_merged"], false);
        assert_eq!(receipt["commit_sha"], integrated);
        assert_eq!(receipt["diff_stat"]["added"], 1);
    }
    mcp.close();
    assert!(fx
        .resident_owner
        .borrow_mut()
        .as_mut()
        .is_some_and(|owner| owner.try_wait().unwrap().is_none()));
    assert_eq!(
        Store::open_readonly(&fx.db)
            .unwrap()
            .get_heartbeat()
            .unwrap()
            .unwrap()
            .status,
        "running",
        "MCP stdio EOF must not stop the resident scheduler"
    );
}

#[test]
fn killed_run_settles_auto_merge_while_mcp_serves_the_same_scheduler() {
    run_gated_auto_merge(false);
}

#[test]
fn duplicate_resident_scheduler_does_not_recover_online_work() {
    let fx = Fixture::new(true);
    let busy_worker = fx.dir.path().join("duplicate-worker");
    fx.start_resident_scheduler(
        fx.command("scheduler")
            .env("ORCH_PHASE2_WORKER_GATE", &busy_worker),
    );

    let mut mcp = Mcp::start(&fx);
    let id = mcp.dispatch(brief(Some("demo"), &["local"]));
    wait_until(|| busy_worker.with_extension("started").exists());
    let store = Store::open_readonly(&fx.db).unwrap();
    assert_eq!(
        store.get_task_record(&id).unwrap().execution_state,
        ExecutionState::Running
    );

    let duplicate = fx.command("scheduler").output().unwrap();
    assert!(duplicate.status.success(), "{duplicate:?}");
    assert!(duplicate.stdout.is_empty(), "{duplicate:?}");
    assert!(duplicate.stderr.is_empty(), "{duplicate:?}");
    assert!(fx
        .resident_owner
        .borrow_mut()
        .as_mut()
        .is_some_and(|owner| owner.try_wait().unwrap().is_none()));
    assert_eq!(
        store.get_heartbeat().unwrap().unwrap().status,
        "running",
        "duplicate startup must not mark the resident owner stopped"
    );
    assert_eq!(
        store.get_task_record(&id).unwrap().execution_state,
        ExecutionState::Running,
        "duplicate startup must not recover the primary owner's active task"
    );

    fs::write(&busy_worker, []).unwrap();
    assert_eq!(
        parse_receipt(&fx.collect(&id, "30"), 0)["execution_state"],
        "ready"
    );
    mcp.close();
    assert!(fx
        .resident_owner
        .borrow_mut()
        .as_mut()
        .is_some_and(|owner| owner.try_wait().unwrap().is_none()));
}

#[test]
fn automatic_merge_cas_drift_requires_new_manual_approval() {
    run_gated_auto_merge(true);
}

#[test]
fn restricted_host_job_rejects_cold_enqueue_and_can_use_an_online_owner() {
    const CONFIG: &str = "ORCH_PHASE2_RESTRICTED_CONFIG";
    const BRIEF: &str = "ORCH_PHASE2_RESTRICTED_BRIEF";
    const ONLINE: &str = "ORCH_PHASE2_RESTRICTED_ONLINE";
    if let Some(config) = std::env::var_os(CONFIG) {
        use std::{io, mem::size_of, os::windows::io::FromRawHandle, ptr};
        use windows_sys::Win32::System::{
            JobObjects::{
                AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
                SetInformationJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
                JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            },
            Threading::GetCurrentProcess,
        };

        let job = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
        assert!(!job.is_null(), "{}", io::Error::last_os_error());
        let handle = unsafe { std::os::windows::io::OwnedHandle::from_raw_handle(job) };
        let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        assert_ne!(
            unsafe {
                SetInformationJobObject(
                    job,
                    JobObjectExtendedLimitInformation,
                    (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                    size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                )
            },
            0,
            "{}",
            io::Error::last_os_error()
        );
        assert_ne!(
            unsafe { AssignProcessToJobObject(job, GetCurrentProcess()) },
            0,
            "{}",
            io::Error::last_os_error()
        );
        // The test subprocess owns the job until it exits.
        std::mem::forget(handle);

        let output = Command::new(ORCH)
            .args(["run", "--config"])
            .arg(config)
            .arg("--brief-file")
            .arg(std::env::var_os(BRIEF).unwrap())
            .arg("--request-id")
            .arg(Uuid::new_v4().to_string())
            .output()
            .unwrap();
        if std::env::var_os(ONLINE).is_some() {
            let (_, receipt) = parse_run(&output, 0, "task_id");
            assert_eq!(receipt["execution_state"], "ready");
        } else {
            assert_eq!(output.status.code(), Some(22));
            assert!(output.stdout.is_empty());
            let error: Value = serde_json::from_slice(&output.stderr).unwrap();
            assert_eq!(error["error"], "unsupported_host_job");
            assert!(error["detail"]
                .as_str()
                .unwrap()
                .contains("outside that job"));
        }
        return;
    }

    let fx = Fixture::new(true);
    let brief = fx.manifest("brief.json", brief(Some("demo"), &["local"]));
    let run_host = |online| {
        let mut host = Command::new(std::env::current_exe().unwrap());
        host.args([
            "--exact",
            "restricted_host_job_rejects_cold_enqueue_and_can_use_an_online_owner",
            "--nocapture",
        ])
        .env(CONFIG, &fx.config)
        .env(BRIEF, &brief);
        if online {
            host.env(ONLINE, "1");
        }
        let output = host.output().unwrap();
        assert!(
            output.status.success(),
            "stdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    };
    run_host(false);
    let db = rusqlite::Connection::open(&fx.db).unwrap();
    let count = |table: &str| {
        db.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
            row.get::<_, u32>(0)
        })
        .unwrap()
    };
    assert_eq!(count("tasks"), 0);
    assert_eq!(count("requests"), 0);
    assert_eq!(count("mcp_requests"), 0);
    fx.start_resident_scheduler(&fx.command("scheduler"));
    let mcp = Mcp::start(&fx);
    run_host(true);
    assert_eq!(count("tasks"), 1);
    mcp.close();
    assert!(fx
        .resident_owner
        .borrow_mut()
        .as_mut()
        .is_some_and(|owner| owner.try_wait().unwrap().is_none()));
}

#[test]
fn standalone_wait_recovers_queued_work_and_marks_interrupted_attempt() {
    let fx = Fixture::new(true);
    let config = fs::read_to_string(&fx.config)
        .unwrap()
        .replace(
            "wait_interval_ms = 25",
            "wait_interval_ms = 25\nsol_max_parallel = 1",
        )
        .replace(
            "path_conflict_policy = \"reject\"",
            "path_conflict_policy = \"serialize\"",
        );
    fs::write(&fx.config, config).unwrap();
    let gate = fx.dir.path().join("block-worker");
    fx.start_test_scheduler(fx.command("serve").env("ORCH_PHASE2_WORKER_GATE", &gate));
    let mut mcp = Mcp::start(&fx);
    let interrupted = mcp.dispatch(brief(Some("demo"), &["local"]));
    wait_until(|| gate.with_extension("started").exists());
    let queued = mcp.dispatch(brief(Some("demo"), &["local"]));
    let store = Store::open_readonly(&fx.db).unwrap();
    assert_eq!(
        store.get_task_record(&queued).unwrap().execution_state,
        ExecutionState::Queued
    );
    fx.owner.borrow_mut().take();
    mcp.close();

    let plain = fx
        .command("wait")
        .arg(&queued)
        .args(["--timeout", "0"])
        .output()
        .unwrap();
    assert_eq!(parse_receipt(&plain, 20)["error"], "wait_timeout");
    assert_eq!(
        store.get_task_record(&interrupted).unwrap().execution_state,
        ExecutionState::Running
    );
    let settled = recover_with_wait(&fx, &queued);
    assert_eq!(parse_receipt(&settled, 0)["execution_state"], "ready");
    let failed = parse_receipt(&fx.collect(&interrupted, "0"), 14);
    assert_eq!(failed["reason_code"], "runtime_interrupted");
    fx.wait_stopped();
    let stopped = store.get_heartbeat().unwrap().unwrap().updated_at;
    assert_eq!(
        parse_receipt(&fx.collect(&queued, "0"), 0)["execution_state"],
        "ready"
    );
    assert_eq!(store.get_heartbeat().unwrap().unwrap().updated_at, stopped);
}

fn recover_with_wait(fx: &Fixture, id: &str) -> Output {
    let output = fx.collect(id, "30");
    if detachment_available() {
        return output;
    }
    assert_eq!(parse_receipt(&output, 22)["error"], "unsupported_host_job");
    fx.start_test_scheduler(&fx.command("serve"));
    fx.collect(id, "30")
}

#[test]
fn standalone_wait_recovers_interrupted_automatic_finalization() {
    let fx = Fixture::new(true);
    let old = git(&fx.repo, &["rev-parse", INTEGRATION_REF]);
    let gate = fx.dir.path().join("block-validation");
    fx.start_test_scheduler(fx.command("serve").env("ORCH_PHASE2_FINALIZE_GATE", &gate));
    let mut mcp = Mcp::start(&fx);
    let mut submitted = brief(Some("demo"), &["local"]);
    submitted["auto_merge"] = json!("low_risk");
    let id = mcp.dispatch(submitted);
    wait_until(|| gate.with_extension("started").exists());
    fx.owner.borrow_mut().take();
    mcp.close();

    let unrelated = fx
        .dir
        .path()
        .join("worktrees")
        .join(format!("_integ_{id}_unrelated"));
    fs::create_dir(&unrelated).unwrap();
    let sentinel = unrelated.join("keep.txt");
    fs::write(&sentinel, "unrelated directory").unwrap();
    let receipt = parse_receipt(&recover_with_wait(&fx, &id), 0);
    assert_eq!(receipt["auto_merged"], false);
    assert_eq!(
        receipt["auto_merge_block_reason"],
        "reconciled_reverted_to_pending"
    );
    assert_eq!(receipt["finalize_state"], "pending");
    assert_eq!(git(&fx.repo, &["rev-parse", INTEGRATION_REF]), old);
    assert_eq!(fs::read_to_string(sentinel).unwrap(), "unrelated directory");
    fx.assert_task_worktree(&id, true);
}

#[tokio::test]
async fn standalone_graph_wait_recovers_applied_cas_and_retries_leased_cleanup() {
    let fx = Fixture::new(true);
    let file = fx.manifest("graph-cas.json", graph_manifest("demo"));
    let output = fx.output(&mut fx.run("--graph-file", &file, Uuid::new_v4()));
    let (id, _) = parse_run(&output, 0, "graph_id");
    fx.wait_stopped();

    let mut store = Store::open(&fx.db).unwrap();
    let task = store.list_graph_tasks(&id).unwrap().pop().unwrap();
    let artifacts = store.list_task_artifacts(&task.id).unwrap();
    assert!(!artifacts.is_empty());
    let planned = task.candidate_oid.as_deref().unwrap();
    let worktree = fx.dir.path().join("worktrees").join(&task.id);
    let worktree = worktree.to_str().unwrap();
    // A Git lock survives process death. Startup releases the dead owner's SQLite leases.
    git(&fx.repo, &["worktree", "lock", worktree]);
    let finalization = store
        .begin_graph_finalization(
            &id,
            "interrupted-graph-merge",
            FinalizeAction::Merge,
            INTEGRATION_REF,
            &task.base_oid,
            true,
        )
        .unwrap();
    store
        .set_finalization_planned_oid(&finalization, planned)
        .unwrap();
    assert!(store.list_merging_graph_finalizations().unwrap()[0].remove_requested);
    git(
        &fx.repo,
        &["update-ref", INTEGRATION_REF, planned, &task.base_oid],
    );

    assert_eq!(
        parse_receipt(&fx.collect(&id, "0"), 20)["error"],
        "wait_timeout"
    );
    let recovered = parse_receipt(&recover_with_wait(&fx, &id), 0);
    assert_eq!(recovered["finalize_state"], "merged");
    assert_eq!(recovered["commit_sha"], planned);
    assert_eq!(recovered["cleanup_state"], "cleanup_pending");
    fx.assert_task_worktree(&task.id, true);
    fx.wait_stopped();
    git(&fx.repo, &["worktree", "unlock", worktree]);

    let config = Config::load(&fx.config).unwrap();
    store.acquire_worktree_lease(&task.id).unwrap();
    orch_runtime::git::reconcile_finalizations(&mut store, &config)
        .await
        .unwrap();
    assert_eq!(
        parse_receipt(&fx.collect(&id, "0"), 0)["cleanup_state"],
        "cleanup_pending"
    );
    fx.assert_task_worktree(&task.id, true);
    store.release_worktree_lease(&task.id).unwrap();

    fx.start_test_scheduler(&fx.command("serve"));
    let cleaned = parse_receipt(&fx.collect(&id, "0"), 0);
    assert_eq!(cleaned["finalize_state"], "merged");
    assert_eq!(cleaned["commit_sha"], planned);
    assert_eq!(cleaned["cleanup_state"], "removed");
    assert_eq!(git(&fx.repo, &["rev-parse", INTEGRATION_REF]), planned);
    let reflog = git(
        &fx.repo,
        &["reflog", "show", "--format=%H", INTEGRATION_REF],
    );
    assert_eq!(reflog.lines().filter(|&entry| entry == planned).count(), 1);
    fx.assert_task_worktree(&task.id, false);
    assert_eq!(
        store.list_task_artifacts(&task.id).unwrap().len(),
        artifacts.len()
    );
}

#[test]
fn database_configuration_owner_rejects_stale_clients_and_retires_removed_repos() {
    let fx = Fixture::new(true);
    fx.start_test_scheduler(&fx.command("serve"));
    let binding = || {
        fx.command("check-config")
            .arg("--check-ledger")
            .output()
            .unwrap()
    };
    assert!(binding().status.success());
    let mut old_mcp = Mcp::start(&fx);
    let file = fx.manifest("registered.json", brief(Some("demo"), &[]));
    let output = fx.output(&mut fx.run("--brief-file", &file, Uuid::new_v4()));
    let (historical, _) = parse_run(&output, 0, "task_id");
    let original = fs::read_to_string(&fx.config).unwrap();
    let other_config = fx.dir.path().join("alternate.toml");
    fs::write(
        &other_config,
        original.replace(
            &fx.repo.display().to_string(),
            &fx.dir.path().join("different-root").display().to_string(),
        ),
    )
    .unwrap();
    let wrong_run = || {
        fx.command_at("run", &other_config)
            .arg("--brief-file")
            .arg(&file)
            .arg("--request-id")
            .arg(Uuid::new_v4().to_string())
            .output()
            .unwrap()
    };
    assert_cli_rejected(&wrong_run(), "configuration_mismatch");
    for cmd in ["serve", "scheduler"] {
        assert_cli_rejected(
            &fx.command_at(cmd, &other_config).output().unwrap(),
            "configuration_mismatch",
        );
    }
    let store = Store::open_readonly(&fx.db).unwrap();
    let registered = store.resolve_repo_config("demo").unwrap();
    let updated_runtime = original
        .replace(
            "path_conflict_policy = \"reject\"",
            "path_conflict_policy = \"serialize\"",
        )
        .replace("task_deadline_s = 60", "task_deadline_s = 59");
    fs::write(&fx.config, &updated_runtime).unwrap();
    assert_eq!(binding().status.code(), Some(10));
    assert_cli_rejected(
        &fx.run("--brief-file", &file, Uuid::new_v4())
            .output()
            .unwrap(),
        "configuration_mismatch",
    );
    assert_eq!(store.resolve_repo_config("demo").unwrap(), registered);
    assert!(store.resolve_repo_config("added").is_err());
    assert_eq!(
        parse_receipt(&fx.collect(&historical, "3"), 22)["error"],
        "configuration_mismatch"
    );
    let db = rusqlite::Connection::open(&fx.db).unwrap();
    let count = || {
        db.query_row("SELECT COUNT(*) FROM tasks", [], |row| row.get::<_, u32>(0))
            .unwrap()
    };
    assert_eq!(count(), 1);

    fx.wait_stopped();
    let updated = updated_runtime
        .replace("[repos.demo]", "[repos.added]\npolicy_version = 7")
        .replace("[repos.demo.checks]", "[repos.added.checks]");
    fs::write(&fx.config, updated).unwrap();
    assert_cli_rejected(&wrong_run(), "configuration_mismatch");
    assert_eq!(
        old_mcp.rpc("initialize", json!({}))["error"]["message"],
        "configuration_mismatch"
    );
    old_mcp.close();
    assert_eq!(store.resolve_repo_config("demo").unwrap(), registered);
    assert_eq!(count(), 1);

    fx.start_test_scheduler(&fx.command("serve"));
    let mut mcp = Mcp::start(&fx);
    let old_graph = fx.manifest("retired-graph.json", graph_manifest("demo"));
    for (flag, manifest) in [("--brief-file", &file), ("--graph-file", &old_graph)] {
        assert_cli_rejected(
            &fx.run(flag, manifest, Uuid::new_v4()).output().unwrap(),
            "unknown_repo",
        );
    }
    assert_eq!(count(), 1);
    assert_eq!(store.resolve_repo_config("demo").unwrap(), registered);
    assert_eq!(
        store.resolve_repo_config("added").unwrap().policy_version,
        7
    );
    let before = parse_receipt(&fx.collect(&historical, "0"), 0);
    let (error, discarded) = mcp.finalize(&historical, "discard", &before["decision_token"]);
    assert!(!error, "{discarded}");
    assert_eq!(discarded["cleanup_state"], "removed");
    fx.assert_task_worktree(&historical, false);
    let mut by_path = brief(None, &[]);
    by_path["repo_path"] = json!(fx.repo);
    let path_file = fx.manifest("by-path.json", by_path);
    let (id, _) = parse_run(
        &fx.output(&mut fx.run("--brief-file", &path_file, Uuid::new_v4())),
        0,
        "task_id",
    );
    let task = store.get_task_record(&id).unwrap();
    assert_eq!(task.repo_id, "added");
    assert_eq!(
        (task.deadline_at.unwrap() - task.created_at).num_seconds(),
        59
    );
    mcp.close();
}

#[test]
fn cli_and_mcp_share_task_and_graph_submission_ids_in_both_directions() {
    let fx = Fixture::new(true);
    fx.start_test_scheduler(&fx.command("serve"));
    let mut mcp = Mcp::start(&fx);
    for graph in [false, true] {
        let (flag, field) = if graph {
            ("--graph-file", "graph_id")
        } else {
            ("--brief-file", "task_id")
        };
        for cli_first in [true, false] {
            let request_id = Uuid::new_v4();
            let alternate_id = request_id.to_string().to_uppercase();
            let payload = if graph {
                graph_manifest("demo")
            } else {
                brief(Some("demo"), &[])
            };
            let mut embedded = payload.clone();
            embedded["request_id"] = json!(alternate_id);
            let file = fx.manifest(
                "submission.json",
                if cli_first {
                    payload.clone()
                } else {
                    embedded.clone()
                },
            );
            let run = || parse_run(&fx.run(flag, &file, request_id).output().unwrap(), 0, field).0;
            let mcp_input = if graph { payload.clone() } else { embedded };
            let run_id = cli_first.then(run);
            let (error, mcp_result) = mcp.submit(graph, &alternate_id, mcp_input);
            assert!(!error, "{mcp_result}");
            assert_eq!(mcp_result["deduplicated"], cli_first);
            let id = run_id.unwrap_or_else(run);
            assert_eq!(mcp_result[field], id);

            let mut changed = payload;
            if graph {
                changed["nodes"][0]["brief"]["objective"] = json!("Changed logical payload");
            } else {
                changed["objective"] = json!("Changed logical payload");
            }
            let changed_file = fx.manifest("changed.json", changed.clone());
            assert_cli_rejected(
                &fx.run(flag, &changed_file, request_id).output().unwrap(),
                "idempotency_conflict",
            );
            let (error, conflict) = mcp.submit(graph, &request_id.to_string(), changed.clone());
            assert!(error);
            assert_eq!(conflict["error"], "idempotency_conflict");
            changed["request_id"] = json!(Uuid::new_v4().to_string());
            let contradictory = fx.manifest("contradictory.json", changed.clone());
            assert_cli_rejected(
                &fx.run(flag, &contradictory, request_id).output().unwrap(),
                "validation_error",
            );
            if !graph {
                let (error, response) = mcp.submit(false, &request_id.to_string(), changed);
                assert!(error);
                assert_eq!(response["error"], "validation_error");
            }
            let receipt = parse_receipt(&fx.collect(&id, "0"), 0);
            let (error, discarded) = mcp.finalize(&id, "discard", &receipt["decision_token"]);
            assert!(!error, "{discarded}");
            assert_eq!(discarded["cleanup_state"], "removed");
        }
    }
    mcp.close();
}

#[test]
fn legacy_submission_hashes_replay_without_duplicating_or_weakening_payload_checks() {
    for (graph, tool) in [
        (false, "run"),
        (false, "dispatch"),
        (true, "run"),
        (true, "dispatch_graph"),
    ] {
        let fx = Fixture::new(true);
        let config = Config::load(&fx.config).unwrap();
        let defaults = config.runtime.task_defaults();
        let mut store = Store::open(&fx.db).unwrap();
        store.sync_repos(&config).unwrap();
        let uuid = Uuid::new_v4();
        let legacy_key = if tool == "run" {
            uuid.to_string()
        } else {
            uuid.to_string().to_uppercase()
        };
        let mut payload = if graph {
            graph_manifest("demo")
        } else {
            brief(Some("demo"), &[])
        };
        let mut submitted = payload.clone();
        if tool != "run" {
            submitted["request_id"] = json!(if graph {
                legacy_key.clone()
            } else {
                uuid.simple().to_string()
            });
        }
        let base = "0000000000000000000000000000000000000000";
        let id = if graph {
            let spec: GraphSpec = serde_json::from_value(submitted).unwrap();
            store
                .enqueue_graph_idempotent(tool, &legacy_key, &spec, base, defaults)
                .unwrap()
                .graph_id
        } else {
            let brief: TaskBrief = serde_json::from_value(submitted).unwrap();
            store
                .enqueue_task_idempotent(tool, &legacy_key, &brief, base, defaults)
                .unwrap()
                .receipt
                .id
        };
        drop(store);

        fx.start_test_scheduler(&fx.command("serve"));
        let mut mcp = Mcp::start(&fx);
        let (flag, field) = if graph {
            ("--graph-file", "graph_id")
        } else {
            ("--brief-file", "task_id")
        };
        let (error, response) = mcp.submit(graph, &uuid.to_string(), payload.clone());
        assert!(!error, "{response}");
        assert_eq!(response[field], id);
        assert_eq!(response["deduplicated"], true);
        let file = fx.manifest("legacy-replay.json", payload.clone());
        assert_eq!(
            parse_run(&fx.run(flag, &file, uuid).output().unwrap(), 0, field).0,
            id
        );
        if graph {
            payload["nodes"][0]["brief"]["objective"] = json!("Different from the legacy graph");
        } else {
            payload["objective"] = json!("Different from the legacy task");
        }
        let (error, response) = mcp.submit(graph, &uuid.to_string(), payload);
        assert!(error);
        assert_eq!(response["error"], "idempotency_conflict");
        let db = rusqlite::Connection::open(&fx.db).unwrap();
        assert_eq!(
            db.query_row("SELECT COUNT(*) FROM tasks", [], |row| row.get::<_, u32>(0))
                .unwrap(),
            1,
        );
        mcp.close();
    }
}

#[test]
fn same_channel_fallback_can_pass_but_cannot_auto_merge() {
    let fx = Fixture::new(true);
    let before = git(&fx.repo, &["rev-parse", INTEGRATION_REF]);
    // The Hydrogen fixture returns prose, so the ordinary review must fall back.
    let _ = adhoc_read_fixture(&fx);
    let worker = fx.dir.path().join("fake-codex.ps1");
    let author = fs::read_to_string(&worker).unwrap();
    let reviewer = r#"
$request = [Console]::In.ReadToEnd()
if ($request -match 'Read-only second review via sol_fallback .*?candidate_oid ([a-f0-9]+)') {
    $review = @{verdict='pass'; candidate_oid=$Matches[1]; blockers=@()} | ConvertTo-Json -Compress
    '{"type":"thread.started","thread_id":"fallback-session"}'
    @{type='item.completed'; item=@{id='i2'; type='agent_message'; text=$review}} | ConvertTo-Json -Depth 4 -Compress
    '{"type":"turn.completed","usage":{"input_tokens":1,"output_tokens":1}}'
    exit 0
}
"#;
    fs::write(worker, format!("{reviewer}{author}")).unwrap();
    let mut spec = brief(Some("demo"), &["local"]);
    spec["second_review"] = json!("always");
    let file = fx.manifest("brief.json", spec);
    let mut cmd = fx.run("--brief-file", &file, Uuid::new_v4());
    let (id, receipt) = parse_run(&fx.output(cmd.arg("--auto-merge-low-risk")), 0, "task_id");
    assert_eq!(receipt["second_review"]["status"], "pass", "{receipt}");
    assert_eq!(receipt["second_review"]["assurance"], "same_channel");
    assert_eq!(receipt["second_review"]["review_channel"], "sol_fallback");
    assert_eq!(
        receipt["auto_merge_block_reason"],
        "independent_review_required"
    );
    assert_eq!(receipt["finalize_state"], "pending");
    assert_eq!(git(&fx.repo, &["rev-parse", INTEGRATION_REF]), before);
    fx.assert_task_worktree(&id, true);
}

#[test]
fn concurrent_run_replays_one_task_and_missing_checks_block_auto_merge() {
    let fx = Fixture::new(true);
    let file = fx.manifest("brief.json", brief(Some("demo"), &[]));
    let request = Uuid::new_v4();
    let mut first = fx.run("--brief-file", &file, request);
    let mut second = fx.run("--brief-file", &file, request);
    for command in [&mut first, &mut second] {
        command
            .arg("--auto-merge-low-risk")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
    }
    let first = fx.spawn(&mut first);
    let second = fx.spawn(&mut second);
    let a = parse_run(&first.wait_with_output().unwrap(), 0, "task_id");
    let b = parse_run(&second.wait_with_output().unwrap(), 0, "task_id");
    assert_eq!(a, b);
    assert_eq!(
        a.1["auto_merge_block_reason"],
        "repository_checks_not_selected"
    );
    assert_eq!(a.1["finalize_state"], "pending");
    fx.assert_task_worktree(&a.0, true);
}

#[test]
fn registered_linked_path_runs_registered_checks_and_preserves_diverged_target() {
    let fx = Fixture::new(true);
    let base = git(&fx.repo, &["rev-parse", "HEAD"]);
    let tree = git(&fx.repo, &["rev-parse", "HEAD^{tree}"]);
    let integration = git(
        &fx.repo,
        &[
            "commit-tree",
            &tree,
            "-p",
            &base,
            "-m",
            "integration update",
        ],
    );
    git(
        &fx.repo,
        &["update-ref", INTEGRATION_REF, &integration, &base],
    );
    fs::write(fx.repo.join("upstream.txt"), "main update\n").unwrap();
    git(&fx.repo, &["add", "upstream.txt"]);
    git(&fx.repo, &["commit", "-m", "advance main fixture"]);
    let linked = fx.dir.path().join("linked");
    git(
        &fx.repo,
        &["worktree", "add", "--detach", linked.to_str().unwrap()],
    );
    let file = fx.manifest("brief.json", brief(None, &[]));
    let out = fx.output(
        fx.run("--brief-file", &file, Uuid::new_v4())
            .arg("--repo-path")
            .arg(&linked),
    );
    let (id, receipt) = parse_run(&out, 0, "task_id");
    assert_eq!(receipt["baseline_status"], "diverged");
    assert_eq!(receipt["checks"]["local"], "pass");
    assert!(receipt["checks"].get("git_diff_check").is_none());
    assert_eq!(git(&fx.repo, &["rev-parse", INTEGRATION_REF]), integration);
    let store = Store::open_readonly(&fx.db).unwrap();
    let task = store.get_task_record(&id).unwrap();
    assert_eq!(task.repo_id, "demo");
    assert_eq!(task.base_oid, integration);
}

#[test]
fn adhoc_alias_conflicts_and_fresh_scheduler_finalizes_persisted_repository() {
    let fx = Fixture::new(false);
    let brief_path = fx.manifest("adhoc.json", brief(None, &[]));
    let out = fx.output(
        fx.run("--brief-file", &brief_path, Uuid::new_v4())
            .arg("--repo-path")
            .arg(&fx.repo)
            .arg("--auto-merge-low-risk"),
    );
    let (id, receipt) = parse_run(&out, 0, "task_id");
    assert_eq!(receipt["checks"]["git_diff_check"], "pass");
    assert_eq!(
        receipt["auto_merge_block_reason"],
        "target_ref_not_integration"
    );
    let token = receipt["decision_token"].as_str().unwrap();
    let linked = fx.dir.path().join("linked");
    git(
        &fx.repo,
        &["worktree", "add", "--detach", linked.to_str().unwrap()],
    );
    let conflict = fx.output(
        fx.run("--brief-file", &brief_path, Uuid::new_v4())
            .arg("--repo-path")
            .arg(&linked),
    );
    assert_eq!(conflict.status.code(), Some(22));
    assert!(String::from_utf8_lossy(&conflict.stderr).contains("path conflict"));

    fx.wait_stopped();
    assert_eq!(parse_receipt(&fx.collect(&id, "0"), 0), receipt);
    let mut mcp = Mcp::start(&fx);
    let (err, finalized) = mcp.tool(
        "task_finalize",
        json!({
            "id": id, "request_id": Uuid::new_v4().to_string(),
            "action":"merge", "cleanup":"remove", "decision_token":token
        }),
    );
    assert!(!err, "{finalized}");
    let finalized: Value = serde_json::from_str(&finalized).unwrap();
    let target = finalized["target_ref"].as_str().unwrap();
    assert!(target.starts_with("refs/orch/adhoc/"));
    assert_eq!(finalized["new_oid"], git(&fx.repo, &["rev-parse", target]));
    assert_eq!(finalized["cleanup_state"], "removed");
    fx.assert_task_worktree(&id, false);
    mcp.close();
}

#[test]
fn historical_adhoc_id_cannot_select_policy_or_replay_public_dispatch() {
    let fx = Fixture::new(false);
    let file = fx.manifest("adhoc.json", brief(None, &[]));
    let out = fx.output(
        fx.run("--brief-file", &file, Uuid::new_v4())
            .arg("--repo-path")
            .arg(&fx.repo),
    );
    let (id, _) = parse_run(&out, 0, "task_id");
    fx.wait_stopped();

    let mut store = Store::open(&fx.db).unwrap();
    let adhoc_id = store.get_task_record(&id).unwrap().repo_id;
    let mut public = brief(Some(&adhoc_id), &[]);
    public["allowed_globs"] = json!(["legacy.txt"]);
    let request_id = Uuid::new_v4().to_string();
    let db = rusqlite::Connection::open(&fx.db).unwrap();
    // Model a request accepted before public dispatch enforced registration.
    db.execute("UPDATE repos SET is_adhoc = 0 WHERE id = ?1", [&adhoc_id])
        .unwrap();
    let legacy = store
        .enqueue_task_idempotent(
            "dispatch",
            &request_id,
            &serde_json::from_value::<TaskBrief>(public.clone()).unwrap(),
            "0000000000000000000000000000000000000000",
            Config::load(&fx.config).unwrap().runtime.task_defaults(),
        )
        .unwrap();
    store
        .transition_execution_state(
            &legacy.receipt.id,
            0,
            ExecutionState::Canceled,
            "fixture_legacy_request",
            None,
            None,
        )
        .unwrap();
    db.execute("UPDATE repos SET is_adhoc = 1 WHERE id = ?1", [&adhoc_id])
        .unwrap();
    drop(store);
    drop(db);

    git(&fx.repo, &["branch", "orch/integration"]);
    let mut config = fs::read_to_string(&fx.config).unwrap();
    config.push_str(&registered_policy(
        &fx.repo,
        &fx.dir.path().join("check.ps1"),
    ));
    fs::write(&fx.config, config).unwrap();
    let mut mcp = Mcp::start(&fx);
    let store = Store::open_readonly(&fx.db).unwrap();
    assert_eq!(
        store.resolve_repo_config("demo").unwrap().target_ref,
        INTEGRATION_REF
    );
    for request_id in [request_id, Uuid::new_v4().to_string()] {
        let (error, response) = mcp.tool(
            "dispatch",
            json!({"request_id": request_id, "brief": public}),
        );
        assert!(error, "{response}");
        assert_eq!(
            serde_json::from_str::<Value>(&response).unwrap()["error"],
            "unknown_repo"
        );
    }
    let direct = fx.manifest("public.json", public);
    let rejected = fx.output(&mut fx.run("--brief-file", &direct, Uuid::new_v4()));
    assert_eq!(rejected.status.code(), Some(22));
    assert!(rejected.stdout.is_empty());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("unknown repository"));
    assert_eq!(store.get_task_record(&id).unwrap().repo_id, adhoc_id);
    mcp.close();
}

#[test]
fn verified_linked_worktree_replaces_missing_adhoc_root_for_new_and_old_tasks() {
    let fx = Fixture::new(false);
    let first = fx.linked_worktree("linked-first");
    let second = fx.linked_worktree("linked-second");
    let file = fx.manifest("first.json", brief(None, &[]));
    let out = fx.output(
        fx.run("--brief-file", &file, Uuid::new_v4())
            .arg("--repo-path")
            .arg(&first),
    );
    let (older, receipt) = parse_run(&out, 0, "task_id");
    fx.wait_stopped();

    git(&fx.repo, &["worktree", "remove", first.to_str().unwrap()]);
    fs::write(
        second.join("Cargo.toml"),
        "local manifest outside task baseline\n",
    )
    .unwrap();
    let mut submitted = brief(None, &[]);
    submitted["allowed_globs"] = json!(["second.txt"]);
    let file = fx.manifest("second.json", submitted);
    let out = fx.output(
        fx.run("--brief-file", &file, Uuid::new_v4())
            .arg("--repo-path")
            .arg(&second)
            .env("ORCH_PHASE2_WORKER_FILE", "second.txt"),
    );
    let (newer, result) = parse_run(&out, 0, "task_id");
    assert_eq!(result["checks"]["git_diff_check"], "pass");
    assert!(result["checks"].get("cargo_test").is_none());
    let store = Store::open_readonly(&fx.db).unwrap();
    let older_task = store.get_task_record(&older).unwrap();
    let newer_task = store.get_task_record(&newer).unwrap();
    assert_eq!(older_task.repo_id, newer_task.repo_id);
    let repo = store.resolve_repo_config(&older_task.repo_id).unwrap();
    assert_eq!(
        repo.root.canonicalize().unwrap(),
        second.canonicalize().unwrap()
    );
    assert_eq!(repo.checks.len(), 1);

    let mut mcp = Mcp::start(&fx);
    let (error, merged) = mcp.finalize(&older, "merge", &receipt["decision_token"]);
    assert!(!error, "{merged}");
    assert_eq!(merged["target_ref"], repo.target_ref);
    assert_eq!(
        merged["new_oid"],
        git(&fx.repo, &["rev-parse", &repo.target_ref])
    );
    fx.assert_task_worktree(&older, false);
    fx.assert_task_worktree(&newer, true);
    mcp.close();
}

fn adhoc_read_fixture(fx: &Fixture) -> Value {
    let gateway = fx.dir.path().join("fake-gemlatch.cmd");
    fs::write(&gateway, "@echo off\r\npowershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File \"%~dp0fake-gemlatch.ps1\"\r\n").unwrap();
    fs::write(
        gateway.with_extension("ps1"),
        r#"
$ErrorActionPreference = 'Stop'
if (!(Test-Path -LiteralPath '.git' -PathType Leaf)) { exit 7 }
if ($env:ORCH_PHASE2_READ_GATE) {
    [IO.File]::WriteAllText("$env:ORCH_PHASE2_READ_GATE.started", $PWD.Path)
    while (!(Test-Path -LiteralPath $env:ORCH_PHASE2_READ_GATE)) { Start-Sleep -Milliseconds 30 }
}
if ($env:ORCH_PHASE2_READ_FAILURE) { exit 2 }
'{"task_id":"gl_fixture","status":"completed","session_id":"read_fixture","summary":"Fixture read report"}'
"#,
    ).unwrap();
    let config = fs::read_to_string(&fx.config).unwrap().replace(
        "[workers.hydrogen]",
        &format!("[workers.hydrogen]\ngemlatch_bin = '{}'", gateway.display()),
    );
    fs::write(&fx.config, config).unwrap();
    json!({
        "schema_version": 1, "kind": "recon", "access": "read", "repo_path": fx.repo,
        "objective": "Read the fixture and publish a report.", "allowed_globs": []
    })
}

#[test]
fn adhoc_reads_reclaim_successful_and_failed_worktrees_preserving_artifacts() {
    for fails in [false, true] {
        let fx = Fixture::new(false);
        let submitted = adhoc_read_fixture(&fx);
        let file = fx.manifest("read.json", submitted);
        let mut command = fx.run("--brief-file", &file, Uuid::new_v4());
        if fails {
            command.env("ORCH_PHASE2_READ_FAILURE", "1");
        }
        let (id, receipt) = parse_run(
            &fx.output(&mut command),
            if fails { 14 } else { 0 },
            "task_id",
        );
        assert_eq!(receipt["cleanup_state"], "removed");
        fx.assert_task_worktree(&id, false);
        let store = Store::open_readonly(&fx.db).unwrap();
        let artifact = store
            .get_latest_task_artifact(&id, "gemlatch_receipt")
            .unwrap()
            .unwrap();
        assert!(fx
            .dir
            .path()
            .join("artifacts")
            .join(artifact.rel_path)
            .is_file());
        if !fails {
            let report = store
                .get_latest_task_artifact(&id, "report")
                .unwrap()
                .unwrap();
            assert_eq!(
                fs::read_to_string(fx.dir.path().join("artifacts").join(report.rel_path)).unwrap(),
                "Fixture read report",
            );
        }
    }
}

#[test]
fn adhoc_read_cleanup_waits_for_cancel_and_recovers_after_scheduler_death() {
    for interrupted in [false, true] {
        let fx = Fixture::new(false);
        let submitted = adhoc_read_fixture(&fx);
        let gate = fx.dir.path().join("block-read");
        fx.start_test_scheduler(fx.command("serve").env("ORCH_PHASE2_READ_GATE", &gate));
        let mut mcp = Mcp::start(&fx);
        let id = mcp.dispatch(submitted);
        let started = gate.with_extension("started");
        wait_until(|| fs::read_to_string(&started).is_ok_and(|path| !path.is_empty()));
        let worker_path = PathBuf::from(fs::read_to_string(started).unwrap());
        let worktree = fx.dir.path().join("worktrees").join(&id);
        assert_eq!(
            worker_path.canonicalize().unwrap(),
            worktree.canonicalize().unwrap()
        );
        fx.assert_task_worktree(&id, true);
        let receipt = if interrupted {
            fx.owner.borrow_mut().take();
            mcp.close();
            let receipt = parse_receipt(&recover_with_wait(&fx, &id), 14);
            assert_eq!(receipt["reason_code"], "runtime_interrupted");
            receipt
        } else {
            let (error, canceled) = mcp.tool(
                "task_cancel",
                json!({"id": id, "request_id": Uuid::new_v4().to_string()}),
            );
            assert!(!error, "{canceled}");
            mcp.close();
            parse_receipt(&fx.collect(&id, "30"), 13)
        };
        assert_eq!(receipt["cleanup_state"], "removed");
        fx.assert_task_worktree(&id, false);
        assert!(fx
            .dir
            .path()
            .join("artifacts")
            .join(&id)
            .join("gemlatch_brief_attempt_1.txt")
            .is_file());
    }
}

#[tokio::test]
async fn terminal_merge_and_discard_retry_cleanup_without_ref_updates() {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;

    for action in ["merge", "discard"] {
        let fx = Fixture::new(true);
        let before = git(&fx.repo, &["rev-parse", INTEGRATION_REF]);
        let file = fx.manifest("brief.json", brief(Some("demo"), &["local"]));
        let (id, receipt) = parse_run(
            &fx.output(&mut fx.run("--brief-file", &file, Uuid::new_v4())),
            0,
            "task_id",
        );
        let worktree = fx.dir.path().join("worktrees").join(&id);
        let locked_file = if action == "merge" {
            Some(
                fs::OpenOptions::new()
                    .read(true)
                    .share_mode(FILE_SHARE_READ)
                    .open(worktree.join("work.txt"))
                    .unwrap(),
            )
        } else {
            git(&fx.repo, &["worktree", "lock", worktree.to_str().unwrap()]);
            None
        };
        let mut mcp = Mcp::start(&fx);
        let (error, finalized) = mcp.finalize(&id, action, &receipt["decision_token"]);
        assert!(!error, "{finalized}");
        assert_eq!(finalized["cleanup_state"], "cleanup_pending");
        let settled_target = git(&fx.repo, &["rev-parse", INTEGRATION_REF]);
        assert_eq!(settled_target == before, action == "discard");
        mcp.close();
        fx.wait_stopped();
        drop(locked_file);
        if action == "discard" {
            git(
                &fx.repo,
                &["worktree", "unlock", worktree.to_str().unwrap()],
            );
        }

        // If another reader still holds the worktree, cleanup remains pending.
        let mut store = Store::open(&fx.db).unwrap();
        store.acquire_worktree_lease(&id).unwrap();
        let retry = || {
            fx.command("maint")
                .args(["--cleanup-task", &id])
                .output()
                .unwrap()
        };
        let attempt = retry();
        assert_eq!(attempt.status.code(), Some(10), "{attempt:?}");
        assert!(worktree.exists());
        let cfg = Config::load(&fx.config).unwrap();
        orch_runtime::git::reconcile_finalizations(&mut store, &cfg)
            .await
            .unwrap();
        assert_eq!(
            store.get_task_record(&id).unwrap().cleanup_state,
            CleanupState::CleanupPending
        );
        assert!(worktree.exists());
        store.release_worktree_lease(&id).unwrap();

        if action == "merge" {
            // Simulate the path being reused after Git dropped its registration.
            let partial = fx.dir.path().join("partial-worktree");
            fs::rename(&worktree, &partial).unwrap();
            fs::create_dir(&worktree).unwrap();
            let sentinel = worktree.join("unrelated.txt");
            fs::write(&sentinel, "keep this directory").unwrap();
            orch_runtime::git::reconcile_finalizations(&mut store, &cfg)
                .await
                .unwrap();
            assert_eq!(
                fs::read_to_string(&sentinel).unwrap(),
                "keep this directory"
            );
            assert_eq!(
                store.get_task_record(&id).unwrap().cleanup_state,
                CleanupState::CleanupPending
            );
            fs::remove_file(sentinel).unwrap();
            fs::remove_dir(&worktree).unwrap();
            fs::rename(partial, &worktree).unwrap();

            // A nested folder that cannot be listed must defer the entire
            // retry, including readable siblings, until a later startup.
            use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS;
            let nested = worktree.join("target").join("locked");
            fs::create_dir_all(&nested).unwrap();
            let busy = fs::OpenOptions::new()
                .read(true)
                .share_mode(0)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
                .open(&nested)
                .unwrap();
            let sibling = worktree.join("a-sibling.txt");
            fs::write(&sibling, "keep").unwrap();
            assert_eq!(retry().status.code(), Some(10));
            orch_runtime::git::reconcile_finalizations(&mut store, &cfg)
                .await
                .unwrap();
            assert_eq!(fs::read_to_string(sibling).unwrap(), "keep");
            assert_eq!(
                store.get_task_record(&id).unwrap().cleanup_state,
                CleanupState::CleanupPending
            );
            drop(busy);
        }

        let attempt = retry();
        assert!(attempt.status.success(), "{attempt:?}");
        assert!(!worktree.exists());
        assert!(!retry().status.success());
        let mcp = Mcp::start(&fx);
        let recovered = parse_receipt(&fx.collect(&id, "0"), 0);
        assert_eq!(recovered["cleanup_state"], "removed");
        assert_eq!(recovered["finalize_state"], finalized["finalize_state"]);
        if action == "merge" {
            assert_eq!(recovered["commit_sha"], settled_target);
            assert_eq!(recovered["diff_stat"]["added"], 1);
        }
        assert_eq!(
            git(&fx.repo, &["rev-parse", INTEGRATION_REF]),
            settled_target
        );
        fx.assert_task_worktree(&id, false);
        mcp.close();
    }
}

#[test]
fn adhoc_rejects_invalid_paths_and_checks_whitespace_committed_by_worker() {
    let fx = Fixture::new(false);
    let subdir = fx.repo.join("subdir");
    fs::create_dir(&subdir).unwrap();
    let invalid = fx.manifest("adhoc.json", brief(None, &[]));
    let rejected = fx.output(
        fx.run("--brief-file", &invalid, Uuid::new_v4())
            .arg("--repo-path")
            .arg(subdir),
    );
    assert_eq!(rejected.status.code(), Some(22));
    assert!(rejected.stdout.is_empty());

    // Start on a fresh database so the fake worker inherits this fixture flag.
    let fx = Fixture::new(false);
    let mut submitted = brief(None, &[]);
    submitted["repo_path"] = json!(fx.repo);
    let brief_path = fx.manifest("adhoc.json", submitted);
    let out = fx.output(
        fx.run("--brief-file", &brief_path, Uuid::new_v4())
            .env("ORCH_PHASE2_BAD_WHITESPACE", "1"),
    );
    let (_, receipt) = parse_run(&out, 10, "task_id");
    assert_eq!(receipt["checks"]["git_diff_check"], "fail");
    assert_eq!(receipt["acceptance"], "fail");
}

fn language_fixture(
    fx: &Fixture,
    files: &[(&str, &str)],
    worker: &str,
    expected: i32,
) -> (String, Value) {
    for (file, text) in files {
        let path = fx.repo.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }
    git(&fx.repo, &["add", "."]);
    git(&fx.repo, &["commit", "-m", "project checks"]);
    let script = fx.dir.path().join("fake-codex.ps1");
    let contents = fs::read_to_string(&script).unwrap();
    fs::write(
        &script,
        contents.replace(
            "[IO.File]::AppendAllText((Join-Path $PWD $file), \"change`n\")",
            worker,
        ),
    )
    .unwrap();
    let mut submitted = brief(None, &[]);
    submitted["repo_path"] = json!(fx.repo);
    submitted["allowed_globs"] = json!(["**"]);
    let file = fx.manifest("language.json", submitted);
    let out = fx.output(
        fx.run("--brief-file", &file, Uuid::new_v4())
            .env("ORCH_PHASE2_TEST_SECRET", "must-not-reach-project"),
    );
    parse_run(&out, expected, "task_id")
}

#[test]
fn adhoc_languages_mixed_nested_projects_rechecked_at_merge() {
    let fx = Fixture::new(false);
    let (id,receipt) = language_fixture(&fx, &[
        ("py/pyproject.toml", "[project]\nname='demo'\n"),
        ("py/module.py", "answer=41\n"),
        ("py/tests/test_demo.py", "import os,unittest,module\nclass Test(unittest.TestCase):\n def test_answer(self):\n  self.assertEqual(module.answer,42)\n  self.assertNotIn('ORCH_PHASE2_TEST_SECRET',os.environ)\n"),
        ("web/package.json",r#"{"scripts":{"pretest":"exit 1","test":"node --test test.js","lint":"node --check test.js","typecheck":"node --check test.js","build":"node --check test.js"}}"#),
        ("web/test.js", "require('node:test')('checks candidate',()=>{if (process.env.ORCH_PHASE2_TEST_SECRET || !require('fs').readFileSync('demo.ts','utf8').includes('42')) throw Error('candidate')})\n"),
        ("web/demo.ts", "export const answer=41;\n"),
        ("other/package.json",r#"{"scripts":{"test":"exit 1"}}"#),
    ],r#"[IO.File]::WriteAllText((Join-Path $PWD 'py/module.py'), 'answer=42')
    [IO.File]::WriteAllText((Join-Path $PWD 'web/demo.ts'), 'export const answer=42;')"#,0);
    for name in [
        "git_diff_check",
        "python_compile",
        "python_unittest",
        "npm_typecheck",
        "npm_lint",
        "npm_test",
        "npm_build",
    ] {
        assert_eq!(receipt["checks"][name], "pass", "{receipt}");
    }
    fx.wait_stopped();
    let mut mcp = Mcp::start(&fx);
    let (err, finalized) = mcp.tool("task_finalize",json!({"id":id,"request_id":Uuid::new_v4().to_string(),"action":"merge","cleanup":"remove","decision_token":receipt["decision_token"]}));
    assert!(!err, "{finalized}");
    mcp.close();
    let evidence = fs::read_dir(fx.dir.path().join("artifacts").join(&id).join("checks"))
        .unwrap()
        .count();
    assert!(
        evidence >= 12,
        "checks were not repeated in integration worktree: {evidence}"
    );
}

#[test]
fn adhoc_languages_reject_syntax_failures_test_failures_and_changed_scripts() {
    for (files,worker,check) in [
        (vec![("package.json", "{}"),("web/package.json",r#"{"scripts":{"test":"exit 1"}}"#)],"[IO.File]::Delete((Join-Path $PWD 'web/package.json'))","project_checks"),
        (vec![("main.py","x=1\n")],"[IO.File]::WriteAllText((Join-Path $PWD 'main.py'), 'def bad(')","python_compile"),
        (vec![("main.py","x=1\n"),("tests/test_bad.py","import unittest\nclass Test(unittest.TestCase):\n def test_fail(self): self.fail()\n")],"[IO.File]::WriteAllText((Join-Path $PWD 'main.py'), 'x=2')","python_unittest"),
        (vec![("main.py","x=1\n"),("tests/test_rewrite.py","import unittest,pathlib\nclass Test(unittest.TestCase):\n def test_write(self): pathlib.Path('main.py').write_text('x=3')\n")],"[IO.File]::WriteAllText((Join-Path $PWD 'main.py'), 'x=2')","candidate_consistency"),
        (vec![("main.py","x=1\n"),("tests/test_empty.py","import unittest\n")],"[IO.File]::WriteAllText((Join-Path $PWD 'main.py'), 'x=2')","python_unittest"),
        (vec![("demo.js","var a=1\n"),("package.json",r#"{"scripts":{"test":"node -e \"process.exit(1)\""}}"#)],"[IO.File]::WriteAllText((Join-Path $PWD 'demo.js'), 'var a=2')","npm_test"),
        (vec![("package.json",r#"{"scripts":{"test":"node test.js"}}"#)],r#"[IO.File]::WriteAllText((Join-Path $PWD 'package.json'), '{"scripts":{"test":"echo changed"}}')"#,"project_checks"),
    ] {
        let fx = Fixture::new(false);
        let (_,receipt) = language_fixture(&fx,&files,worker,10);
        assert_eq!(receipt["acceptance"],"fail","{receipt}");
        assert_eq!(receipt["checks"][check],"fail","{receipt}");
    }
}

#[test]
fn adhoc_languages_without_test_suites_are_explicit() {
    let fx = Fixture::new(false);
    let (_, receipt) = language_fixture(
        &fx,
        &[
            ("main.py", "x=1\n"),
            ("main.js", "var a=1\n"),
            ("a.ts", "const b=1;\n"),
        ],
        r#"[IO.File]::WriteAllText((Join-Path $PWD 'main.py'), 'x=2')
    [IO.File]::WriteAllText((Join-Path $PWD 'a.ts'), 'const b=2;')
    [IO.File]::WriteAllText((Join-Path $PWD 'main.js'), 'var a=2')"#,
        0,
    );
    assert_eq!(receipt["checks"]["python_compile"], "pass");
    assert_eq!(receipt["checks"]["node_check"], "pass");
    assert_eq!(receipt["checks"]["python_tests"], "not_run");
    assert_eq!(receipt["checks"]["javascript_tests"], "not_run");
    assert_eq!(receipt["checks"]["frontend_static_check"], "not_run");
}

#[test]
fn adhoc_languages_pytest_detected_and_missing_runner_does_not_pass() {
    let available = Command::new("python")
        .args(["-B", "-c", "import pytest"])
        .output()
        .is_ok_and(|o| o.status.success());
    let fx = Fixture::new(false);
    let (_, receipt) = language_fixture(
        &fx,
        &[
            ("demo.py", "x=1\n"),
            (
                "tests/test_demo.py",
                "from demo import x\ndef test_answer():\n assert x == 2\n",
            ),
        ],
        "[IO.File]::WriteAllText((Join-Path $PWD 'demo.py'), 'x=2')",
        if available { 0 } else { 10 },
    );
    assert_eq!(
        receipt["checks"]["python_pytest"],
        if available { "pass" } else { "fail" }
    );
    assert_eq!(receipt["checks"]["python_compile"], "pass");
}

#[test]
fn adhoc_detects_cargo_and_reconciles_cleanup_after_ref_update() {
    let fx = Fixture::new(false);
    fs::write(
        fx.repo.join("Cargo.toml"),
        r#"
[package]
name = "orch-adhoc-fixture"
version = "0.1.0"
edition = "2021"
[lib]
path = "lib.rs"
"#,
    )
    .unwrap();
    fs::write(fx.repo.join("lib.rs"), "pub fn answer() -> u32 { 42 }\n").unwrap();
    fs::write(fx.repo.join(".gitignore"), "/target/\n/Cargo.lock\n").unwrap();
    git(&fx.repo, &["add", "."]);
    git(&fx.repo, &["commit", "-m", "cargo fixture"]);

    let mut submitted = brief(None, &[]);
    submitted["repo_path"] = json!(fx.repo);
    let file = fx.manifest("cargo.json", submitted);
    let out = fx.output(&mut fx.run("--brief-file", &file, Uuid::new_v4()));
    let (id, receipt) = parse_run(&out, 0, "task_id");
    assert_eq!(receipt["checks"]["cargo_test"], "not_run");
    assert_eq!(receipt["acceptance_grade"], "C");
    assert_eq!(receipt["checks"]["git_diff_check"], "pass");
    fx.wait_stopped();

    // Simulate an interrupted finalization after its ref CAS and before cleanup.
    let mut store = Store::open(&fx.db).unwrap();
    let task = store.get_task_record(&id).unwrap();
    let repo = store.resolve_repo_config(&task.repo_id).unwrap();
    let planned = task.candidate_oid.unwrap();
    let finalization = store
        .begin_finalization(&NewFinalizationRecord {
            task_id: id.clone(),
            action: FinalizeAction::Merge,
            approved_digest: planned.clone(),
            target_ref: repo.target_ref.clone(),
            old_oid: task.base_oid.clone(),
            new_oid: None,
            phase: "merging".to_owned(),
            cleanup_state: CleanupState::None,
            reason_code: None,
        })
        .unwrap();
    store
        .set_finalization_planned_oid(&finalization, &planned)
        .unwrap();
    drop(store);
    let db = rusqlite::Connection::open(&fx.db).unwrap();
    db.execute(
        "UPDATE finalizations SET remove_requested = 1 WHERE id = ?1",
        [&finalization],
    )
    .unwrap();
    drop(db);
    git(
        &fx.repo,
        &["update-ref", &repo.target_ref, &planned, &task.base_oid],
    );

    let mcp = Mcp::start(&fx);
    let reconciled = parse_receipt(&fx.collect(&id, "0"), 0);
    assert_eq!(reconciled["finalize_state"], "merged");
    assert_eq!(reconciled["commit_sha"], planned);
    assert_eq!(reconciled["cleanup_state"], "removed");
    assert_eq!(git(&fx.repo, &["rev-parse", &repo.target_ref]), planned);
    fx.assert_task_worktree(&id, false);
    mcp.close();
}

#[test]
fn dag_opt_in_blocks_auto_merge_but_preserves_base_from_and_decision() {
    let fx = Fixture::new(true);
    let mut parent = brief(Some("demo"), &[]);
    parent["auto_merge"] = json!("low_risk");
    let graph = fx.manifest("graph.json", json!({
        "schema_version":1, "repo_id":"demo", "result_node_ids":["child"],
        "nodes":[
            {"node_id":"parent","brief":parent},
            {"node_id":"child","base_from":"parent","depends_on":["parent"],"brief":brief(Some("demo"), &[])}
        ]
    }));
    let out = fx.output(
        fx.run("--graph-file", &graph, Uuid::new_v4())
            .arg("--auto-merge-low-risk"),
    );
    let (id, receipt) = parse_run(&out, 0, "graph_id");
    assert_eq!(
        receipt["auto_merge_block_reason"],
        "graph_auto_merge_unsupported"
    );
    let nodes = receipt["nodes"].as_array().unwrap();
    let parent = nodes
        .iter()
        .find(|node| node["node_id"] == "parent")
        .unwrap();
    let child = nodes
        .iter()
        .find(|node| node["node_id"] == "child")
        .unwrap();
    assert_eq!(child["base_oid"], parent["candidate_oid"]);
    let parent_id = parent["task_id"].as_str().unwrap();
    let child_id = child["task_id"].as_str().unwrap();
    let parent_path = fx.dir.path().join("worktrees").join(parent_id);
    fx.assert_task_worktree(parent_id, true);
    git(
        &fx.repo,
        &["worktree", "lock", parent_path.to_str().unwrap()],
    );

    let mut mcp = Mcp::start(&fx);
    let (err, finalized) = mcp.finalize(&id, "merge", &receipt["decision_token"]);
    assert!(!err, "{finalized}");
    assert_eq!(finalized["cleanup_state"], "cleanup_pending");
    assert_eq!(
        git(&fx.repo, &["show", "refs/heads/orch/integration:work.txt"]),
        "baseline\nchange\nchange"
    );
    mcp.close();
    fx.wait_stopped();
    git(
        &fx.repo,
        &["worktree", "unlock", parent_path.to_str().unwrap()],
    );

    let mcp = Mcp::start(&fx);
    let recovered = parse_receipt(&fx.collect(&id, "0"), 0);
    assert_eq!(recovered["cleanup_state"], "removed");
    assert_eq!(recovered["commit_sha"], finalized["new_oid"]);
    assert_eq!(
        recovered["commit_sha"],
        git(&fx.repo, &["rev-parse", INTEGRATION_REF])
    );
    fx.assert_task_worktree(parent_id, false);
    fx.assert_task_worktree(child_id, false);
    mcp.close();
}

#[test]
fn adhoc_python_unittest_only_skipped_case_requires_manual_review() {
    let fx = Fixture::new(false);
    let (_, receipt) = language_fixture(
        &fx,
        &[
            ("main.py", "x=1\n"),
            (
                "tests/test_skipped.py",
                "import unittest\n@unittest.skip('skipped')\nclass TestSkipped(unittest.TestCase):\n def test_skipped(self): self.fail()\n",
            ),
        ],
        "[IO.File]::WriteAllText((Join-Path $PWD 'main.py'), 'x=2')",
        0,
    );
    assert_eq!(receipt["checks"]["python_unittest"], "not_run", "{receipt}");
    assert_eq!(receipt["acceptance"], "inconclusive");
    assert_eq!(receipt["acceptance_grade"], "C", "{receipt}");
    assert_eq!(receipt["execution_state"], "ready", "{receipt}");
}

#[test]
fn adhoc_npm_node_test_only_skipped_cases_require_manual_review() {
    let fx = Fixture::new(false);
    let (_, receipt) = language_fixture(
        &fx,
        &[
            ("demo.js", "var a=1\n"),
            (
                "package.json",
                r#"{"scripts":{"test":"node --test"}}"#,
            ),
            (
                "tests/skipped.test.js",
                "const { test } = require('node:test');\ntest.skip('skipped', () => { throw new Error('must not run'); });\n",
            ),
        ],
        "[IO.File]::WriteAllText((Join-Path $PWD 'demo.js'), 'var a=2')",
        0,
    );
    assert_eq!(receipt["checks"]["npm_test"], "not_run", "{receipt}");
    assert_eq!(receipt["acceptance_grade"], "C", "{receipt}");
    assert_eq!(receipt["execution_state"], "ready", "{receipt}");
}

#[test]
fn adhoc_pytest_only_skipped_is_not_a_pass() {
    let installed = Command::new("python")
        .args(["-B", "-c", "import pytest"])
        .output()
        .is_ok_and(|o| o.status.success());
    let fx = Fixture::new(false);
    let (_,receipt)=language_fixture(&fx,&[("hello.py","a=1\n"),("test_hello.py","import pytest\n@pytest.mark.skip(reason='disabled')\ndef test_disabled(): assert False\n")],"[IO.File]::WriteAllText((Join-Path $PWD 'hello.py'), 'a=2')",if installed {0}else{10});
    assert_eq!(
        receipt["checks"]["python_pytest"],
        if installed { "not_run" } else { "fail" }
    );
    assert_eq!(
        receipt["acceptance_grade"],
        if installed { "C" } else { "D" }
    );
}

#[test]
fn static_only_checks_block_automatic_integration() {
    let fx = Fixture::new(true);
    let before = git(&fx.repo, &["rev-parse", INTEGRATION_REF]);
    fs::write(fx.dir.path().join("check.ps1"), "exit 0\n").unwrap();
    let file = fx.manifest("brief.json", brief(Some("demo"), &["local"]));
    let out = fx.output(
        fx.run("--brief-file", &file, Uuid::new_v4())
            .arg("--auto-merge-low-risk"),
    );
    let (_, receipt) = parse_run(&out, 0, "task_id");
    assert_eq!(receipt["acceptance_grade"], "B");
    assert_eq!(
        receipt["auto_merge_block_reason"],
        "functional_evidence_required"
    );
    assert_eq!(receipt["finalize_state"], "pending");
    assert_eq!(git(&fx.repo, &["rev-parse", INTEGRATION_REF]), before);
}

#[test]
fn zero_budget_prevents_calls_before_dispatch() {
    let fx = Fixture::new(true);
    let mut config = fs::read_to_string(&fx.config).unwrap();
    config.push_str("\n[runtime.budget]\nunit='usd'\ndaily_limit=0.0\ntask_limit=1.0\nretry_limit=0.0\nreserve_per_call=0.1\n");
    fs::write(&fx.config, config).unwrap();
    let file = fx.manifest("brief.json", brief(Some("demo"), &["local"]));
    let mut cmd = fx.run("--brief-file", &file, Uuid::new_v4());
    let (_, r) = parse_run(&fx.output(&mut cmd), 10, "task_id");
    assert_eq!(r["reason_summary"], "daily_budget_exceeded");
    let e: Value =
        serde_json::from_str(&fs::read_to_string(fx.dir.path().join("events.jsonl")).unwrap())
            .unwrap();
    assert_eq!(e["blocked_attempts"], 1);
    assert_eq!(e["attempt_metrics"], json!([]));
}

#[test]
fn sensitive_globs_preflight_avoids_the_author_call() {
    let fx = Fixture::new(true);
    let mut b = brief(Some("demo"), &["local"]);
    b["allowed_globs"] = json!(["src/auth/**"]);
    let file = fx.manifest("brief.json", b);
    let mut cmd = fx.run("--brief-file", &file, Uuid::new_v4());
    let (_, r) = parse_run(&fx.output(&mut cmd), 10, "task_id");
    assert_eq!(r["reason_summary"], "reviewer_preflight_failed");
    let e: Value =
        serde_json::from_str(&fs::read_to_string(fx.dir.path().join("events.jsonl")).unwrap())
            .unwrap();
    assert_eq!(e["attempt_metrics"], json!([]));
}
