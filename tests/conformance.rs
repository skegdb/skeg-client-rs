//! Native-protocol conformance, driven by the shared case file.
//!
//! Cases live in `skeg-internal/conformance/native-cases.jsonl` and are the
//! contract for every skeg client. Point `SKEG_CONFORMANCE_DIR` at that
//! directory and `SKEG_BIN` at a skeg binary; without either, the test skips.
//!
//! Every case goes through a public client method, so a missing method is a
//! failure rather than a gap nobody notices. Cases marked `wire_only` are ones
//! a typed client cannot express (wrong arity, ops the server does not
//! implement); the Python validators cover those against the raw wire.

use std::path::PathBuf;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use serde_json::Value;
use skeg_client::{SkegClient, VectorBackend, VectorKind};

#[path = "support/server_log.rs"]
mod server_log;

struct Server {
    child: Child,
    port: u16,
    data_dir: PathBuf,
    log: PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let status = self.child.wait();
        server_log::note(
            &self.log,
            &format!("killed at the end of the test: {status:?}"),
        );
        let _ = std::fs::remove_dir_all(&self.data_dir);
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn spawn_server(bin: &str) -> Option<Server> {
    let port = free_port();
    let data_dir = std::env::temp_dir().join(format!("skeg-rs-conformance-{port}"));
    std::fs::create_dir_all(&data_dir).ok()?;
    let (out, log) = server_log::open("conformance-native");
    let child = Command::new(bin)
        .args([
            "--mode",
            "rw",
            "--protocol",
            "native",
            // The store-wide figures are the operator's: as validate_native.py.
            "--admin-channel",
            "loopback",
            "--addr",
            &format!("127.0.0.1:{port}"),
            "--data-dir",
            data_dir.to_str()?,
        ])
        .stdout(out.try_clone().ok()?)
        .stderr(out)
        .spawn()
        .ok()?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return Some(Server {
                child,
                port,
                data_dir,
                log,
            });
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    None
}

fn vector_of(v: &Value) -> Vec<f32> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_f64().unwrap() as f32)
        .collect()
}

/// The vendored case file (tests/conformance/, written by
/// scripts/sync_conformance.py from one server commit) or the one in
/// `SKEG_CONFORMANCE_DIR`; either must hash to PROVENANCE.json, or the test
/// fails before any case runs.
fn case_file(name: &str) -> String {
    use sha2::Digest;
    let here = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/conformance");
    let provenance: Value =
        serde_json::from_str(&std::fs::read_to_string(here.join("PROVENANCE.json")).unwrap())
            .unwrap();
    let root = std::env::var_os("SKEG_CONFORMANCE_DIR").map_or(here, PathBuf::from);
    let body = std::fs::read(root.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"));
    let got = format!("{:x}", sha2::Sha256::digest(&body));
    let want = provenance["files"][name].as_str().expect("recorded");
    assert_eq!(
        got, want,
        "{name} in {root:?} differs from PROVENANCE.json (server {}); run scripts/sync_conformance.py",
        provenance["server_commit"]
    );
    String::from_utf8(body).unwrap()
}

/// Run one case; `Err(reason)` when it does not hold.
async fn run_case(c: &mut SkegClient, case: &Value) -> Result<(), String> {
    let op = case["op"].as_str().unwrap();
    let a = &case["args"];
    let want = &case["want"];
    let wants_err = want.get("error_contains").is_some() || want.get("error_code").is_some();

    // Unwrap a client call against the case: a success when an error was
    // wanted (or the reverse) is the failure, and the message must match.
    macro_rules! check {
        ($call:expr) => {
            match $call.await {
                Ok(v) => {
                    if wants_err && want.get("error_code").is_none() {
                        return Err(format!("expected a server error, got {:?}", v));
                    }
                    v
                }
                Err(e) => {
                    let text = e.to_string();
                    if !wants_err {
                        return Err(format!("unexpected error: {text}"));
                    }
                    // The code and the reason, each when the case names it.
                    if let Some(code) = want.get("error_code").and_then(Value::as_u64) {
                        match &e {
                            skeg_client::ClientError::Server { code: got, .. }
                                if u64::from(*got as u8) == code => {}
                            other => return Err(format!("error {other:?} is not code {code}")),
                        }
                    }
                    if let Some(want_msg) = want.get("error_contains").and_then(Value::as_str)
                        && !text.contains(want_msg)
                    {
                        return Err(format!("error {text:?} lacks {want_msg:?}"));
                    }
                    return Ok(());
                }
            }
        };
    }

    match op {
        "ping" => {
            check!(c.ping());
        }
        "stats" => {
            check!(c.stats());
        }
        "shards" => {
            check!(c.shards());
        }
        "get" => {
            let got = check!(c.get(a["key"].as_str().unwrap().as_bytes()));
            if let Some(w) = want.get("value").and_then(Value::as_str) {
                let got = got.ok_or_else(|| "want a value, got None".to_string())?;
                if got.as_ref() != w.as_bytes() {
                    return Err(format!("value {got:?} != {w:?}"));
                }
            } else if want.get("error_code").is_some() && got.is_some() {
                return Err(format!("want NotFound, got {got:?}"));
            }
        }
        "set" => {
            check!(c.set(
                a["key"].as_str().unwrap().as_bytes(),
                a["value"].as_str().unwrap().as_bytes()
            ));
        }
        "del" => {
            let got = check!(c.del(a["key"].as_str().unwrap().as_bytes()));
            if let Some(w) = want.get("bool").and_then(Value::as_bool)
                && got != w
            {
                return Err(format!("bool {got} != {w}"));
            }
        }
        "mget" => {
            let keys: Vec<String> = a["keys"]
                .as_array()
                .unwrap()
                .iter()
                .map(|k| k.as_str().unwrap().to_owned())
                .collect();
            let refs: Vec<&[u8]> = keys.iter().map(|k| k.as_bytes()).collect();
            let got = check!(c.mget(&refs));
            if let Some(w) = want.get("mget").and_then(Value::as_array) {
                let expected: Vec<Option<&str>> = w.iter().map(|v| v.as_str()).collect();
                let actual: Vec<Option<String>> = got
                    .iter()
                    .map(|o| o.as_ref().map(|b| String::from_utf8_lossy(b).into_owned()))
                    .collect();
                for (i, exp) in expected.iter().enumerate() {
                    if actual[i].as_deref() != *exp {
                        return Err(format!("mget[{i}] = {:?}, want {:?}", actual[i], exp));
                    }
                }
            }
        }
        "vindex_create" => {
            let kind = a["kind"].as_u64().unwrap() as u8;
            let name = a["name"].as_str().unwrap();
            let dim = a["dim"].as_u64().unwrap() as u32;
            let backend = if a["backend"].as_u64().unwrap() == 0 {
                VectorBackend::Flat
            } else {
                VectorBackend::DiskVamana
            };
            match VectorKind::from_wire(kind) {
                Some(k) => {
                    check!(c.vindex_create(name, dim, k, backend));
                }
                None => {
                    check!(c.vindex_create_raw_kind(name, dim, kind, backend));
                }
            }
        }
        "vindex_drop" => {
            check!(c.vindex_drop(a["name"].as_str().unwrap()));
        }
        "vindex_list" => {
            let rows = check!(c.vindex_list());
            if let Some(w) = want.get("rows_contain").and_then(Value::as_array) {
                let names: Vec<String> = rows.iter().map(|r| r.name.clone()).collect();
                for n in w {
                    let n = n.as_str().unwrap();
                    if !names.iter().any(|x| x == n) {
                        return Err(format!("{n:?} missing from {names:?}"));
                    }
                }
            }
        }
        "vset" => {
            check!(c.vset(
                a["name"].as_str().unwrap(),
                a["id"].as_u64().unwrap(),
                &vector_of(&a["vector"])
            ));
        }
        "vget" => {
            let got = check!(c.vget(a["name"].as_str().unwrap(), a["id"].as_u64().unwrap()));
            if want.get("error_code").is_some() && got.is_some() {
                return Err("want NotFound, got a vector".to_string());
            }
        }
        "vdel" => {
            check!(c.vdel(a["name"].as_str().unwrap(), a["id"].as_u64().unwrap()));
        }
        "vsearch" => {
            let hits = check!(c.vsearch(
                a["name"].as_str().unwrap(),
                &vector_of(&a["query"]),
                a["k"].as_u64().unwrap() as u32
            ));
            if let Some(n) = want.get("hits_len").and_then(Value::as_u64)
                && hits.len() != n as usize
            {
                return Err(format!("want {n} hits, got {}", hits.len()));
            }
            if let Some(top) = want.get("hits_top_id").and_then(Value::as_u64) {
                match hits.first() {
                    Some((id, _)) if *id == top => {}
                    other => return Err(format!("top hit {other:?} != id {top}")),
                }
            }
        }
        other => return Err(format!("no client method drives op {other:?}")),
    }

    if let Some(v) = want.get("version").and_then(Value::as_u64)
        && v != u64::from(skeg_client::PROTOCOL_V1)
    {
        return Err(format!("client speaks v1, case wants v{v}"));
    }
    Ok(())
}

/// v1 cases whose state only the v2 cases build (a TurboQuant index): with
/// those not driven, these assert nothing, so they are not driven either.
const NEEDS_V2_STATE: &[&str] = &["vindex.list.v1.refuses.turboquant"];

#[tokio::test]
async fn native_conformance() {
    let Ok(bin) = std::env::var("SKEG_BIN") else {
        assert!(
            std::env::var("SKEG_REQUIRE_SERVER").as_deref() != Ok("1"),
            "SKEG_REQUIRE_SERVER=1: set SKEG_BIN"
        );
        eprintln!("skipping: set SKEG_BIN");
        return;
    };
    let body = case_file("native-cases.jsonl");
    let cases: Vec<Value> = body
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("case is valid JSON"))
        .collect();

    let server = spawn_server(&bin).expect("skeg server did not start");
    // This client speaks native v1 only: a v2 case, and the native hello,
    // which only v2 carries, are not driven, and are counted as such.
    let mut v1 = SkegClient::connect(("127.0.0.1", server.port))
        .await
        .unwrap();

    let (mut passed, mut skipped, mut not_driven) = (0usize, 0usize, 0usize);
    let mut failures = Vec::new();
    for case in &cases {
        let id = case["id"].as_str().unwrap();
        if case.get("wire_only").is_some()
            || case.get("unvalidated").is_some()
            || case.get("raw_payload").is_some()
        {
            skipped += 1;
            continue;
        }
        let version = case.get("version").and_then(Value::as_u64).unwrap_or(1);
        if version != 1
            || case["op"] == "native_hello"
            || NEEDS_V2_STATE.contains(&case["id"].as_str().unwrap())
        {
            not_driven += 1;
            continue;
        }
        match run_case(&mut v1, case).await {
            Ok(()) => passed += 1,
            Err(reason) => failures.push(format!("{id}: {reason}")),
        }
    }

    assert!(
        failures.is_empty(),
        "{} case(s) failed:\n  {}",
        failures.len(),
        failures.join("\n  ")
    );
    assert!(passed > 0, "no case ran");
    eprintln!(
        "{passed} native cases passed, {skipped} skipped (wire-only), {not_driven} not driven (native v2)"
    );
}
