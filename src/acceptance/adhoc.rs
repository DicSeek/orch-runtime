//! Additional checks for writes to unregistered repositories. Only fixed
//! commands and existing project scripts are accepted, never shell text from a brief.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Read,
    path::{Path, PathBuf},
};

use crate::{
    executors::{build_command_spec, resolve_executable},
    git::{ChangeKind, ChangedPath},
    platform::CommandSpec,
};

use super::normalize_and_check_repo_path;
use sha2::{Digest, Sha256};

/// Compare working files before and after project commands. A passing check
/// must not silently add or rewrite files that will later be frozen.
pub(super) fn candidate_files(
    root: &Path,
    changes: &[ChangedPath],
) -> Result<BTreeMap<String, Option<[u8; 32]>>, String> {
    let mut files = BTreeMap::new();
    let mut buffer = vec![0; 64 * 1024];
    for change in changes.iter().filter(|c| c.kind != ChangeKind::Ignored) {
        for raw in std::iter::once(&change.path).chain(&change.old_path) {
            let name = normalize_and_check_repo_path(root, raw)?;
            if files.contains_key(&name) {
                continue;
            }
            let path = root.join(&name);
            let digest = if path.is_file() {
                let mut file = fs::File::open(&path).map_err(|e| format!("{name}: {e}"))?;
                let mut hash = Sha256::new();
                loop {
                    let count = file.read(&mut buffer).map_err(|e| format!("{name}: {e}"))?;
                    if count == 0 {
                        break;
                    }
                    hash.update(&buffer[..count]);
                }
                Some(hash.finalize().into())
            } else {
                None
            };
            files.insert(name, digest);
        }
    }
    Ok(files)
}

const COMPILE: &str = r#"import json, pathlib, sys
for name in json.load(sys.stdin.buffer):
    compile(pathlib.Path(name).read_bytes(), name, 'exec', dont_inherit=True)
"#;
const UNITTEST: &str = r#"import os, sys, unittest
if os.path.isdir('src'):
    sys.path.insert(0, os.path.abspath('src'))
suite = unittest.defaultTestLoader.discover(sys.argv[1])
class Results(unittest.TextTestResult):
    passed = 0
    def addSuccess(self, test):
        super().addSuccess(test)
        self.passed += 1
result = unittest.TextTestRunner(resultclass=Results).run(suite)
if not result.testsRun:
    sys.exit('No unittest cases collected. Configure pytest or register the project checks.')
print('\nORCH_TESTS_PASSED=%d' % result.passed)
sys.exit(0 if result.wasSuccessful() else 1)
"#;

const PYTEST: &str = r#"import os, sys, pytest
if os.path.isdir('src'):
    sys.path.insert(0, os.path.abspath('src'))
class Results:
    passed = 0
    def pytest_runtest_logreport(self, report):
        if report.when == 'call' and report.passed and not hasattr(report, 'wasxfail'):
            self.passed += 1
result = Results()
code = pytest.main(['-q', '-p', 'no:cacheprovider'], plugins=[result])
print('\nORCH_TESTS_PASSED=%d' % result.passed)
sys.exit(code)
"#;

#[derive(Default)]
pub(super) struct Plan {
    pub commands: Vec<(String, CommandSpec)>,
    pub skipped: BTreeMap<String, String>,
    ids: BTreeMap<String, usize>,
}

impl Plan {
    fn id(&mut self, check: &str) -> String {
        let n = self.ids.entry(check.to_owned()).or_default();
        *n += 1;
        if *n == 1 {
            check.to_owned()
        } else {
            format!("{check}_{n}")
        }
    }

    fn skip(&mut self, check: &str) {
        let id = self.id(check);
        self.skipped.insert(id, "not_run".to_owned());
    }

    fn add(
        &mut self,
        check: &str,
        cwd: &Path,
        tool: &str,
        args: &[&str],
    ) -> Result<&mut CommandSpec, String> {
        let exe = resolve_executable(Path::new(tool))
            .or_else(|| {
                (tool == "python")
                    .then(|| resolve_executable(Path::new("python3")))
                    .flatten()
            })
            .ok_or_else(|| format!("{check} requires {tool} on PATH"))?;
        let id = self.id(check);
        let mut spec = build_command_spec(
            &exe,
            &args.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
            cwd,
        );
        spec.env.insert("CI".into(), "1".into());
        if tool == "npm" {
            spec.env.insert("NPM_CONFIG_OFFLINE".into(), "true".into());
            spec.env
                .insert("NPM_CONFIG_UPDATE_NOTIFIER".into(), "false".into());
        }
        self.commands.push((id, spec));
        Ok(&mut self.commands.last_mut().expect("just pushed").1)
    }
}

pub(super) fn default_env() -> Vec<String> {
    [
        "PATH",
        "PATHEXT",
        "SystemRoot",
        "ComSpec",
        "WINDIR",
        "TEMP",
        "TMP",
        "TMPDIR",
        "USERPROFILE",
        "HOME",
        "APPDATA",
        "LOCALAPPDATA",
    ]
    .map(str::to_owned)
    .to_vec()
}

fn project_root(root: &Path, path: &Path, markers: &[&str]) -> PathBuf {
    path.ancestors()
        .skip(1)
        .take_while(|dir| dir.starts_with(root))
        .find(|dir| markers.iter().any(|name| dir.join(name).is_file()))
        .unwrap_or(root)
        .to_owned()
}

fn read_small(root: &Path, file: &Path) -> Result<String, String> {
    let rel = file
        .strip_prefix(root)
        .map_err(|_| "outside worktree")?
        .to_string_lossy();
    normalize_and_check_repo_path(root, &rel)?;
    let metadata = file.metadata().map_err(|e| format!("{rel}: {e}"))?;
    if !metadata.is_file() || metadata.len() > 1024 * 1024 {
        return Err(format!("invalid or oversized project file: {rel}"));
    }
    fs::read_to_string(file).map_err(|e| format!("{rel}: {e}"))
}

fn python_tests(plan: &mut Plan, root: &Path, cwd: &Path) -> Result<(), String> {
    let mut pytest = cwd.join("pytest.ini").is_file() || cwd.join("conftest.py").is_file();
    for name in ["pyproject.toml", "setup.cfg", "tox.ini"] {
        let file = cwd.join(name);
        if file.is_file() && read_small(root, &file)?.contains("pytest") {
            pytest = true;
        }
    }
    let mut starts = Vec::new();
    let mut visited = BTreeSet::new();
    for start in ["tests", "test", "."] {
        let dir = cwd.join(start);
        if !dir.is_dir() {
            continue;
        }
        if start != "." {
            normalize_and_check_repo_path(
                root,
                &dir.strip_prefix(root).unwrap().to_string_lossy(),
            )?;
        }
        let mut found = false;
        let mut dirs = vec![dir];
        while let Some(dir) = dirs.pop() {
            if !visited.insert(dir.canonicalize().map_err(|e| e.to_string())?) {
                return Err(
                    "recursive or duplicate test directory requires registered checks".into(),
                );
            }
            for item in fs::read_dir(dir).map_err(|e| e.to_string())? {
                let item = item.map_err(|e| e.to_string())?;
                let path = item.path();
                let name = item.file_name();
                let name = name.to_string_lossy();
                let kind = item.file_type().map_err(|e| e.to_string())?;
                if kind.is_dir() && start != "." && !name.starts_with('.') && name != "__pycache__"
                {
                    normalize_and_check_repo_path(
                        root,
                        &path.strip_prefix(root).unwrap().to_string_lossy(),
                    )?;
                    dirs.push(path);
                } else if kind.is_file()
                    && name.ends_with(".py")
                    && (name.starts_with("test") || name.ends_with("_test.py"))
                {
                    found = true;
                    if !pytest {
                        let content = read_small(root, &path)?;
                        pytest = name.ends_with("_test.py")
                            || content.contains("import pytest")
                            || content.contains("from pytest ")
                            || content.lines().any(|l| {
                                l.starts_with("def test_") || l.starts_with("async def test_")
                            });
                    }
                }
            }
        }
        if found {
            starts.push(start);
        }
    }
    if pytest {
        plan.add("python_pytest", cwd, "python", &["-B", "-c", PYTEST])?;
    } else if starts.is_empty() {
        plan.skip("python_tests");
    } else {
        for start in starts {
            plan.add(
                "python_unittest",
                cwd,
                "python",
                &["-B", "-c", UNITTEST, start],
            )?;
        }
    }
    Ok(())
}

pub(super) async fn plan(root: &Path, base: &str, changes: &[ChangedPath]) -> Result<Plan, String> {
    let mut plan = Plan::default();
    let mut python = BTreeSet::new();
    let mut files = BTreeSet::new();
    let mut javascript: BTreeMap<PathBuf, BTreeSet<PathBuf>> = BTreeMap::new();
    let mut changed = BTreeSet::new();
    for change in changes.iter().filter(|c| c.kind != ChangeKind::Ignored) {
        for path in std::iter::once(&change.path).chain(&change.old_path) {
            let path = root.join(normalize_and_check_repo_path(root, path)?);
            if !changed.insert(path.clone()) {
                continue;
            }
            let name = path
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .to_ascii_lowercase();
            let ext = path
                .extension()
                .unwrap_or_default()
                .to_string_lossy()
                .to_ascii_lowercase();
            if matches!(ext.as_str(), "py" | "pyi" | "pyw")
                || matches!(
                    name.as_str(),
                    "pyproject.toml" | "pytest.ini" | "setup.cfg" | "requirements.txt" | "tox.ini"
                )
            {
                python.insert(project_root(
                    root,
                    &path,
                    &[
                        "pyproject.toml",
                        "setup.cfg",
                        "setup.py",
                        "pytest.ini",
                        "requirements.txt",
                        "tox.ini",
                    ],
                ));
                if matches!(ext.as_str(), "py" | "pyi" | "pyw") && path.is_file() {
                    files.insert(path.strip_prefix(root).unwrap().to_owned());
                }
            }
            if matches!(
                ext.as_str(),
                "js" | "mjs" | "cjs" | "jsx" | "ts" | "tsx" | "cts" | "mts" | "vue" | "svelte"
            ) || matches!(
                name.as_str(),
                "package.json"
                    | "package-lock.json"
                    | "tsconfig.json"
                    | "yarn.lock"
                    | "pnpm-lock.yaml"
            ) {
                // A removed nested manifest must not silently switch to its parent's scripts.
                if name == "package.json" && !path.is_file() {
                    return Err("deleted package.json requires registered project checks".into());
                }
                let cwd = project_root(root, &path, &["package.json"]);
                javascript.entry(cwd).or_default().insert(path);
            }
        }
    }
    if !files.is_empty() {
        let spec = plan.add(
            "python_compile",
            root,
            "python",
            &["-I", "-B", "-c", COMPILE],
        )?;
        spec.stdin_bytes = Some(serde_json::to_vec(&files).map_err(|e| e.to_string())?);
    }
    for dir in python {
        python_tests(&mut plan, root, &dir)?;
    }
    for (cwd, paths) in javascript {
        let manifest = cwd.join("package.json");
        let mut scripts = serde_json::Value::Null;
        if manifest.is_file() {
            let text = read_small(root, &manifest)?;
            let package: serde_json::Value =
                serde_json::from_str(text.trim_start_matches('\u{feff}'))
                    .map_err(|e| format!("package.json: {e}"))?;
            scripts = package["scripts"].clone();
            if !package.is_object() || !(scripts.is_object() || scripts.is_null()) {
                return Err("invalid package.json scripts".into());
            }
            if changed.contains(&manifest) || changed.iter().any(|p| p.ends_with(".npmrc")) {
                let rel = manifest
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .replace('\\', "/");
                let previous =
                    crate::git::run_git(root, vec!["show".into(), format!("{base}:{rel}")], false)
                        .await
                        .ok()
                        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok());
                if previous
                    .as_ref()
                    .map(|p| &p["scripts"])
                    .unwrap_or(&serde_json::Value::Null)
                    != &scripts
                    || changed.iter().any(|p| p.ends_with(".npmrc"))
                {
                    return Err(
                        "changed npm scripts or configuration require registered project checks"
                            .into(),
                    );
                }
            }
        }
        let mut tested = false;
        let mut checked = false;
        for script in ["typecheck", "type-check", "lint", "test", "build"] {
            let Some(value) = scripts[script]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            if script == "test" && value.contains("no test specified") {
                continue;
            }
            plan.add(
                &format!("npm_{}", script.replace('-', "_")),
                &cwd,
                "npm",
                &["--ignore-scripts", "run", script],
            )?;
            tested |= script == "test";
            checked |= script != "test";
        }
        if !tested {
            plan.skip("javascript_tests");
        }
        if !checked {
            let mut skipped_static = false;
            for path in paths.iter().filter(|path| path.is_file()) {
                let ext = path
                    .extension()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .to_ascii_lowercase();
                if matches!(ext.as_str(), "js" | "mjs" | "cjs") {
                    plan.add(
                        "node_check",
                        &cwd,
                        "node",
                        &["--check", &path.to_string_lossy()],
                    )?;
                } else if matches!(
                    ext.as_str(),
                    "ts" | "tsx" | "cts" | "mts" | "jsx" | "vue" | "svelte"
                ) {
                    skipped_static = true;
                }
            }
            if skipped_static {
                plan.skip("frontend_static_check");
            }
        }
    }
    Ok(plan)
}
