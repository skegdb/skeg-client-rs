//! Where a test's server writes its output. Kept after the run, pass or fail:
//! in `SKEG_TEST_EVIDENCE_DIR` when set, else in `skeg-rs-test-logs` under
//! the system temp. The path is printed to stderr.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

/// A new log file for `name`, open for appending.
pub fn open(name: &str) -> (File, PathBuf) {
    let dir = std::env::var_os("SKEG_TEST_EVIDENCE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("skeg-rs-test-logs"));
    std::fs::create_dir_all(&dir).expect("create the server log directory");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = dir.join(format!("{name}-{}-{nanos}.log", std::process::id()));
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .expect("open the server log");
    eprintln!("server log: {}", path.display());
    (file, path)
}

/// A line of the harness's own in the log, between the server's output.
pub fn note(path: &PathBuf, line: &str) {
    if let Ok(mut f) = OpenOptions::new().append(true).open(path) {
        let _ = writeln!(f, "--- {line}");
    }
}
