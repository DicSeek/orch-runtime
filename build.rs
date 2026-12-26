use sha2::{Digest, Sha256};
use std::{env, fs, path::Path};

// Include local changes and source archives without requiring Git at build time.
fn collect(path: &Path, source: &mut Vec<u8>) {
    if path.is_dir() {
        let mut files = fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<Vec<_>>();
        files.sort();
        for file in files {
            if !file.is_symlink()
                && (file.is_dir()
                    || matches!(
                        file.extension().and_then(|s| s.to_str()),
                        Some("rs" | "sql")
                    ))
            {
                collect(&file, source);
            }
        }
    } else {
        source.extend(path.to_string_lossy().replace('\\', "/").as_bytes());
        source.push(0);
        // A Git checkout may expand LF to CRLF. Hash the same source text on
        // both platforms while retaining the exact release file hash separately.
        let text = fs::read_to_string(path).unwrap();
        source.extend(text.replace("\r\n", "\n").as_bytes());
        source.push(0);
    }
}

fn main() {
    let mut source = Vec::new();
    for path in ["Cargo.toml", "Cargo.lock", "build.rs", "src", "migrations"] {
        println!("cargo:rerun-if-changed={path}");
        collect(Path::new(path), &mut source);
    }
    let fingerprint = format!("{:x}", Sha256::digest(source));
    let target = env::var("TARGET").unwrap();
    let profile = env::var("PROFILE").unwrap();
    println!(
        "cargo:rustc-env=ORCH_BUILD={} (source {} {target} {profile})",
        env!("CARGO_PKG_VERSION"),
        &fingerprint[..16]
    );
}
