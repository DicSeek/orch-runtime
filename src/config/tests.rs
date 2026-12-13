use super::*;

#[test]
fn parses_explicit_primary_ref_and_rejects_unknown_repo_field() {
    let explicit = base_valid_toml().replace(
        "target_ref = \"refs/heads/orch/integration\"",
        "target_ref = \"refs/heads/orch/integration\"\nprimary_ref = \"refs/heads/master\"",
    );
    let cfg = Config::parse(&explicit).unwrap();
    assert_eq!(cfg.repos["orch-pilot"].primary_ref, "refs/heads/master");

    let unknown = base_valid_toml().replace(
        "target_ref = \"refs/heads/orch/integration\"",
        "target_ref = \"refs/heads/orch/integration\"\nunknown_repo_field = 1",
    );
    assert!(matches!(
        Config::parse(&unknown),
        Err(ConfigError::Toml { .. })
    ));
}

fn base_valid_toml() -> &'static str {
    r#"
schema_version = 1

[workers.hydrogen]
gateway_endpoint_env = "ORCH_GEMLATCH_LOCAL_ENDPOINT"

[workers.sol]
model = "gpt-5-codex"
credential_env = "ORCH_SOL_CREDENTIAL"

[repos.orch-pilot]
root = 'D:\repos\orch-pilot'
target_ref = "refs/heads/orch/integration"
"#
}

#[test]
fn parses_valid_config_with_defaults() {
    let cfg = Config::parse(base_valid_toml()).unwrap();
    assert_eq!(cfg.workers.sol.provider, "openai");
    assert_eq!(cfg.workers.sol.allowed_providers, vec!["openai"]);
    assert_eq!(cfg.workers.sol.allowed_models, vec![SOL_MODEL]);
    assert_eq!(cfg.workers.sol.effort_for(None), "high");
    assert_eq!(cfg.workers.sol.effort_for(Some(Effort::Xhigh)), "xhigh");
    assert_eq!(cfg.runtime.idle_timeout_s, 180);
    assert_eq!(cfg.runtime.wall_timeout_s, 900);
    assert_eq!(cfg.runtime.timeout_resume_limit, 1);
    assert_eq!(cfg.runtime.quality_repair_limit, 2);
    assert_eq!(cfg.runtime.sol_max_parallel, 5);
    assert_eq!(cfg.repos["orch-pilot"].primary_ref, "refs/heads/main");
    assert!(cfg.runtime.tracejit_bin.is_none());
    assert!(cfg.workers.hydrogen.gemlatch_bin.is_none());
}

#[test]
fn validates_worker_timeouts_independently_from_task_deadline() {
    let with_runtime = |fields: &str| {
        base_valid_toml().replace(
            "[workers.hydrogen]",
            &format!("[runtime]\n{fields}\n\n[workers.hydrogen]"),
        )
    };
    assert!(Config::parse(&with_runtime(
        "task_deadline_s = 10\ntimeout_resume_limit = 0"
    ))
    .is_ok());
    for invalid in [
        "idle_timeout_s = 0",
        "wall_timeout_s = 0",
        "timeout_resume_limit = 2",
    ] {
        assert!(matches!(
            Config::parse(&with_runtime(invalid)),
            Err(ConfigError::Validation(_))
        ));
    }
}

#[test]
fn rejects_unknown_fields() {
    let bad = format!("{}\nunknown_top_key = 1\n", base_valid_toml());
    assert!(matches!(Config::parse(&bad), Err(ConfigError::Toml { .. })));
}

#[test]
fn rejects_non_allowlisted_sol_model() {
    let bad = base_valid_toml().replace("gpt-5-codex", "openai/gpt-5");
    let err = Config::parse(&bad).unwrap_err();
    assert!(matches!(
        err,
        ConfigError::Validation(ValidationError {
            field: "workers.sol.model",
            ..
        })
    ));
}

#[test]
fn allows_default_provider_and_rejects_other_providers() {
    let ok = base_valid_toml().replace(
        "model = \"gpt-5-codex\"",
        "provider = \"openai\"\nmodel = \"gpt-5-codex\"",
    );
    assert_eq!(Config::parse(&ok).unwrap().workers.sol.provider, "openai");

    let bad = base_valid_toml().replace(
        "model = \"gpt-5-codex\"",
        "provider = \"custom-proxy\"\nmodel = \"gpt-5-codex\"",
    );
    assert!(matches!(
        Config::parse(&bad),
        Err(ConfigError::Validation(ValidationError {
            field: "workers.sol.provider",
            ..
        }))
    ));
}

#[test]
fn rejects_plaintext_secret_or_url_in_env_fields() {
    for bad_env in [
        "sk-secret-123",
        "https://localhost:8080",
        "1INVALID",
        "_LEADING",
    ] {
        let bad = base_valid_toml().replace("ORCH_SOL_CREDENTIAL", bad_env);
        assert!(
            matches!(
                Config::parse(&bad),
                Err(ConfigError::Validation(ValidationError {
                    field: "workers.sol.credential_env",
                    ..
                }))
            ),
            "expected {bad_env:?} to be rejected"
        );
    }
}

#[test]
fn rejects_hydrogen_max_parallel_not_one() {
    let bad = base_valid_toml().replace(
        "gateway_endpoint_env = \"ORCH_GEMLATCH_LOCAL_ENDPOINT\"",
        "gateway_endpoint_env = \"ORCH_GEMLATCH_LOCAL_ENDPOINT\"\nmax_parallel = 2",
    );
    assert!(matches!(
        Config::parse(&bad),
        Err(ConfigError::Validation(ValidationError {
            field: "workers.hydrogen.max_parallel",
            ..
        }))
    ));
}

#[test]
fn allows_custom_sol_provider_and_model_when_allowlisted() {
    let custom = base_valid_toml().replace(
        "model = \"gpt-5-codex\"",
        "provider = \"custom-proxy\"\nmodel = \"custom-proxy/gpt-custom\"\nallowed_providers = [\"custom-proxy\"]\nallowed_models = [\"custom-proxy/gpt-custom\"]",
    );
    let cfg = Config::parse(&custom).unwrap();
    assert_eq!(cfg.workers.sol.provider, "custom-proxy");
    assert_eq!(cfg.workers.sol.model, "custom-proxy/gpt-custom");
    assert_eq!(cfg.workers.sol.allowed_providers, vec!["custom-proxy"]);
    assert_eq!(
        cfg.workers.sol.allowed_models,
        vec!["custom-proxy/gpt-custom"]
    );
}

#[test]
fn rejects_empty_or_unsafe_sol_allowlist_entries() {
    let empty_providers = base_valid_toml().replace(
        "model = \"gpt-5-codex\"",
        "model = \"gpt-5-codex\"\nallowed_providers = []",
    );
    assert!(matches!(
        Config::parse(&empty_providers),
        Err(ConfigError::Validation(ValidationError {
            field: "workers.sol.allowed_providers",
            ..
        }))
    ));

    let empty_models = base_valid_toml().replace(
        "model = \"gpt-5-codex\"",
        "model = \"gpt-5-codex\"\nallowed_models = []",
    );
    assert!(matches!(
        Config::parse(&empty_models),
        Err(ConfigError::Validation(ValidationError {
            field: "workers.sol.allowed_models",
            ..
        }))
    ));

    let long_token = "x".repeat(129);
    for bad_provider in [
        "open ai",
        "openai;rm",
        "\"openai\"",
        "open\nai",
        "",
        long_token.as_str(),
    ] {
        let escaped = bad_provider
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('\n', "\\n");
        let toml = base_valid_toml().replace(
            "model = \"gpt-5-codex\"",
            &format!("model = \"gpt-5-codex\"\nallowed_providers = [\"{escaped}\"]"),
        );
        assert!(
            matches!(
                Config::parse(&toml),
                Err(ConfigError::Validation(ValidationError {
                    field: "workers.sol.allowed_providers",
                    ..
                }))
            ),
            "expected invalid allowed_providers entry to fail: {bad_provider:?}"
        );
    }

    for bad_model in [
        "gpt 5",
        "gpt-5&calc",
        "'gpt-5'",
        "gpt\n5",
        "",
        long_token.as_str(),
    ] {
        let escaped = bad_model
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('\n', "\\n");
        let toml = base_valid_toml().replace(
            "model = \"gpt-5-codex\"",
            &format!("model = \"gpt-5-codex\"\nallowed_models = [\"{escaped}\"]"),
        );
        assert!(
            matches!(
                Config::parse(&toml),
                Err(ConfigError::Validation(ValidationError {
                    field: "workers.sol.allowed_models",
                    ..
                }))
            ),
            "expected invalid allowed_models entry to fail: {bad_model:?}"
        );
    }

    let disallowed_model = base_valid_toml().replace(
        "model = \"gpt-5-codex\"",
        "provider = \"openai\"\nmodel = \"gpt-4.1\"\nallowed_providers = [\"openai\"]\nallowed_models = [\"gpt-5-codex\"]",
    );
    assert!(matches!(
        Config::parse(&disallowed_model),
        Err(ConfigError::Validation(ValidationError {
            field: "workers.sol.model",
            ..
        }))
    ));
}

#[test]
fn task_brief_rejects_model_and_provider_overrides() {
    let brief_with_model = r#"{
        "schema_version": 1,
        "repo_id": "orch-pilot",
        "kind": "fix",
        "access": "write",
        "objective": "fix bug",
        "model": "gpt-5-codex"
    }"#;
    assert!(serde_json::from_str::<crate::domain::TaskBrief>(brief_with_model).is_err());

    let brief_with_provider = r#"{
        "schema_version": 1,
        "repo_id": "orch-pilot",
        "kind": "fix",
        "access": "write",
        "objective": "fix bug",
        "provider": "openai"
    }"#;
    assert!(serde_json::from_str::<crate::domain::TaskBrief>(brief_with_provider).is_err());
}
