use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    orch_runtime::cli::run_cli().await
}
