use std::{
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use orch_runtime::store::Store;

pub struct TestScheduler(Child);

impl TestScheduler {
    pub fn start(config: &Path, db: &Path, environment: &Command) -> Self {
        let previous = heartbeat(db).map(|hb| hb.updated_at);
        let mut command = Command::new(env!("CARGO_BIN_EXE_orch"));
        command
            .args(["scheduler", "--config"])
            .arg(config)
            .stdin(Stdio::null())
            .stdout(Stdio::null());
        for (name, value) in environment.get_envs() {
            if let Some(value) = value {
                command.env(name, value);
            } else {
                command.env_remove(name);
            }
        }
        let mut owner = Self(command.spawn().unwrap());
        let start = Instant::now();
        while !heartbeat(db)
            .is_some_and(|hb| hb.status == "running" && Some(hb.updated_at) != previous)
        {
            assert!(owner.0.try_wait().unwrap().is_none(), "scheduler exited");
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "scheduler startup"
            );
            thread::sleep(Duration::from_millis(25));
        }
        owner
    }
}

fn heartbeat(db: &Path) -> Option<orch_runtime::store::HeartbeatState> {
    Store::open_readonly(db).ok()?.get_heartbeat().ok()?
}

impl Drop for TestScheduler {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}
