//! Functional evidence is based on reported test counts, never exit status alone.
use std::collections::BTreeMap;

pub(crate) const FUNCTIONAL: &str = "orch_functional_tests";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Evidence {
    Other,
    Passed(u64),
    NotRun,
    Failed,
}

fn base_id(id: &str) -> &str {
    id.rsplit_once('_')
        .filter(|(_, suffix)| suffix.parse::<usize>().is_ok())
        .map_or(id, |(prefix, _)| prefix)
}

fn count_before(text: &str, label: &str) -> Option<u64> {
    text.split_once(label)?
        .0
        .split_whitespace()
        .last()?
        .parse()
        .ok()
}

// Accept only complete summary rows. In-progress test totals, file counts,
// snapshots, and expected failures are not functional passes.
fn js_summary(line: &str) -> Option<Evidence> {
    let (fields, total, sep) = if let Some(body) = line.strip_prefix("Tests:") {
        let (fields, total) = body.strip_suffix(" total")?.rsplit_once(',')?;
        (fields, total, ',')
    } else {
        let (fields, total) = line
            .strip_prefix("Tests ")?
            .strip_suffix(')')?
            .rsplit_once('(')?;
        (fields, total, '|')
    };
    let total = total.trim().parse::<u64>().ok()?;
    let (mut sum, mut passed) = (0_u64, None);
    for field in fields.split(sep) {
        let (n, state) = field.trim().split_once(' ')?;
        let n = n.parse::<u64>().ok()?;
        sum = sum.checked_add(n)?;
        match state {
            "passed" if passed.is_none() => passed = Some(n),
            "failed" if n > 0 => return Some(Evidence::Failed),
            "skipped" | "todo" | "pending" | "expected fail" | "failed" => (),
            _ => return None,
        }
    }
    Some(match passed {
        Some(n) if n > 0 && sum == total => Evidence::Passed(n),
        _ => Evidence::NotRun,
    })
}

fn unittest_count(total: u64, line: &str) -> Option<u64> {
    if line == "OK" {
        return Some(total);
    }
    let reasons = line.strip_prefix("OK (")?.strip_suffix(')')?;
    reasons.split(',').try_fold(total, |left, reason| {
        let (label, n) = reason.trim().split_once('=')?;
        matches!(label, "skipped" | "expected failures").then_some(())?;
        left.checked_sub(n.parse().ok()?)
    })
}

pub(super) fn observe(id: &str, stdout: &[u8], stderr: &[u8], registered: bool) -> Evidence {
    let id = base_id(id);
    let mut tests = matches!(
        id,
        "python_unittest"
            | "python_pytest"
            | "npm_test"
            | "cargo_test"
            | "rust_test"
            | "test"
            | "tests"
            | "pytest"
            | "unittest"
    );
    let mut passed = 0_u64;
    let mut node = [None; 3];
    for bytes in [stdout, stderr] {
        let text = String::from_utf8_lossy(bytes);
        let mut ran = None;
        for line in text.lines().map(str::trim) {
            // The inline Python runners emit a final count. Registered wrappers can
            // use the same protocol after checking the real test runner's result.
            if let Some(count) = line.strip_prefix("ORCH_TESTS_PASSED=") {
                if registered || matches!(id, "python_unittest" | "python_pytest") {
                    let Ok(n) = count.parse::<u64>() else {
                        return Evidence::Failed;
                    };
                    tests = true;
                    passed = n;
                }
            }
            if registered {
                if let Some((n, _)) = line
                    .strip_prefix("Ran ")
                    .and_then(|s| s.split_once(" test"))
                {
                    ran = n.parse::<u64>().ok();
                    tests = true;
                } else if let Some(total) = ran.take() {
                    if line.is_empty() {
                        ran = Some(total);
                    } else if let Some(n) = unittest_count(total, line) {
                        passed = n;
                    } else if line.starts_with("FAILED") {
                        return Evidence::Failed;
                    }
                }
                // pytest's terminal summary ends with the elapsed duration.
                let row = line.trim_matches('=').trim();
                if let Some((counts, time)) = row.rsplit_once(" in ") {
                    if time
                        .strip_suffix('s')
                        .and_then(|s| s.parse::<f64>().ok())
                        .is_some()
                        && counts.split(", ").all(|part| {
                            part.split_once(' ').is_some_and(|(n, s)| {
                                n.parse::<u64>().is_ok()
                                    && matches!(
                                        s,
                                        "passed"
                                            | "failed"
                                            | "skipped"
                                            | "xfailed"
                                            | "xpassed"
                                            | "deselected"
                                            | "warning"
                                            | "warnings"
                                            | "error"
                                            | "errors"
                                    )
                            })
                        })
                    {
                        tests = true;
                        if counts.contains(" failed") || counts.contains(" error") {
                            return Evidence::Failed;
                        }
                        passed = count_before(counts, " passed").unwrap_or_default();
                    }
                }
            }
            if matches!(id, "cargo_test" | "rust_test") || registered {
                if line.starts_with("test result: FAILED.") {
                    return Evidence::Failed;
                }
                if let Some(summary) = line.strip_prefix("test result: ok. ") {
                    tests = true;
                    if let Some(n) = count_before(summary, " passed;") {
                        if !summary.contains("; 0 failed;") {
                            return Evidence::Failed;
                        }
                        passed = passed.saturating_add(n);
                    }
                }
            }
            if id == "npm_test" || registered {
                if let Some(summary) = js_summary(line) {
                    tests = true;
                    match summary {
                        Evidence::Passed(n) => passed = n,
                        Evidence::Failed => return Evidence::Failed,
                        _ => passed = 0,
                    }
                }
                let Some(summary) = line.strip_prefix("# ").or_else(|| line.strip_prefix("ℹ "))
                else {
                    continue;
                };
                for (i, key) in ["tests ", "pass ", "fail "].iter().enumerate() {
                    if let Some(n) = summary
                        .strip_prefix(key)
                        .and_then(|n| n.parse::<u64>().ok())
                    {
                        node[i] = Some(n);
                    }
                }
            }
        }
    }
    if let [Some(total), Some(ok), Some(failed)] = node {
        tests = true;
        if failed > 0 || ok > total {
            return Evidence::Failed;
        }
        passed = ok;
    }
    if !tests {
        Evidence::Other
    } else if passed > 0 {
        Evidence::Passed(passed)
    } else {
        Evidence::NotRun
    }
}

/// An absent grade on a historical task is not evidence of a pass.
pub(crate) fn grade(checks: &BTreeMap<String, String>) -> Option<&'static str> {
    if checks.is_empty() {
        return None;
    }
    if checks
        .values()
        .any(|v| !matches!(v.as_str(), "pass" | "not_run"))
    {
        return Some("D");
    }
    if checks
        .iter()
        .any(|(k, v)| v == "not_run" && base_id(k) != "frontend_static_check")
    {
        return Some("C");
    }
    if checks.get(FUNCTIONAL).is_some_and(|v| v == "pass")
        && !checks.values().any(|v| v == "not_run")
    {
        return Some("A");
    }
    if checks.keys().any(|k| {
        !matches!(
            k.as_str(),
            "diff_scope" | "git_diff_check" | "candidate_consistency"
        )
    }) {
        Some("B")
    } else {
        Some("C")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn distinguish_pass_skip_unknown_and_broken_reporters() {
        for (id, text, expected) in [
            (
                "npm_test",
                "# tests 1\n# pass 0\n# fail 0\n# skipped 1",
                Evidence::NotRun,
            ),
            (
                "npm_test_2",
                "ℹ tests 4\nℹ pass 2\nℹ fail 0",
                Evidence::Passed(2),
            ),
            (
                "npm_test",
                "ℹ tests 1\nℹ pass 0\nℹ fail 1",
                Evidence::Failed,
            ),
            ("npm_test", "no result", Evidence::NotRun),
            ("npm_test", "# pass 1", Evidence::NotRun),
            ("npm_lint", "ORCH_TESTS_PASSED=1", Evidence::Other),
            ("python_pytest", "ORCH_TESTS_PASSED=0", Evidence::NotRun),
            (
                "python_unittest_2",
                "ORCH_TESTS_PASSED=1",
                Evidence::Passed(1),
            ),
            (
                "rust_test",
                "test result: ok. 0 passed; 0 failed; 5 ignored;",
                Evidence::NotRun,
            ),
            (
                "cargo_test",
                "test result: ok. 1 passed; 0 failed;\ntest result: ok. 0 passed; 0 failed;",
                Evidence::Passed(1),
            ),
        ] {
            assert_eq!(
                observe(id, text.as_bytes(), b"", false),
                expected,
                "{id} {text}"
            );
        }
        assert_eq!(
            observe("custom", b"ORCH_TESTS_PASSED=5", b"", true),
            Evidence::Passed(5)
        );
    }
    #[test]
    fn only_confirmed_complete_functional_evidence_is_a() {
        let mut checks = BTreeMap::from([("lint".to_owned(), "pass".to_owned())]);
        assert_eq!(grade(&checks), Some("B"));
        checks.insert(FUNCTIONAL.into(), "pass".into());
        assert_eq!(grade(&checks), Some("A"));
        checks.insert("npm_test".into(), "not_run".into());
        assert_eq!(grade(&checks), Some("C"));
        checks.insert("check".into(), "fail".into());
        assert_eq!(grade(&checks), Some("D"));
    }

    #[test]
    fn registered_summaries_exclude_skips_and_incomplete_results() {
        for (text, expected) in [
            (
                "Ran 2 tests in 0.02s\n\nOK (skipped=1, expected failures=1)",
                Evidence::NotRun,
            ),
            (
                "Ran 2 tests in 0.02s\n\nOK (skipped=1)",
                Evidence::Passed(1),
            ),
            ("=== 2 skipped, 1 xfailed in 0.01s ===", Evidence::NotRun),
            ("2 skipped, 1 passed in 0.01s", Evidence::Passed(1)),
            ("2 failed, 1 passed in 0.01s", Evidence::Failed),
            ("Tests: 1 skipped, 1 passed, 2 total", Evidence::Passed(1)),
            ("Tests: 1 skipped, 1 todo, 2 total", Evidence::NotRun),
            ("Tests 1 passed | 3 skipped (6)", Evidence::NotRun),
            ("Tests 1 passed | 3 skipped (4)", Evidence::Passed(1)),
            ("Tests 1 failed | 3 passed (4)", Evidence::Failed),
        ] {
            assert_eq!(
                observe("test", b"", text.as_bytes(), true),
                expected,
                "{text}"
            );
        }
    }
}
