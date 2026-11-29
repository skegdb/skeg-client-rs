//! The 0.8 working path on a live server, through `resp::Client`: log in,
//! create a durable disk index, write vectors with metadata, search with a
//! filter, update and delete, restart the server on the same data directory,
//! and find the same index with its contents, metadata, filter and deletion.
//! The index is never created again after the restart.
//!
//! `SKEG_BIN` is the server, `SKEG_CLI_BIN` the skeg-cli that writes the auth
//! store. Without them the test skips, unless `SKEG_REQUIRE_SERVER=1`, which
//! makes their absence a failure.

use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use skeg_client::metadata::{self, Metadata, Value};
use skeg_client::resp::{Backend, Client, ConnectOptions, Error, IndexSpec, Search};

#[path = "support/server_log.rs"]
mod server_log;

const USER: &str = "ana";
const PASSWORD: &str = "live-path-pw-0";

struct Server {
    bin: String,
    store: PathBuf,
    data: PathBuf,
    child: Option<Child>,
    port: u16,
    log: Option<PathBuf>,
}

impl Server {
    fn start(bin: &str, store: &Path, data: &Path) -> Self {
        let mut s = Self {
            bin: bin.to_owned(),
            store: store.to_owned(),
            data: data.to_owned(),
            child: None,
            port: 0,
            log: None,
        };
        s.launch();
        s
    }

    fn launch(&mut self) {
        let listen = self.data.with_extension("listen");
        let _ = std::fs::remove_file(&listen);
        let log = self
            .log
            .get_or_insert_with(|| server_log::open("live-path").1)
            .clone();
        server_log::note(&log, "start");
        let out = std::fs::OpenOptions::new()
            .append(true)
            .open(&log)
            .expect("open the server log");
        let child = Command::new(&self.bin)
            .args([
                "--addr",
                "127.0.0.1:0",
                "--protocol",
                "resp3",
                "--tenant-strict",
                "--tenant-auth",
            ])
            .arg(&self.store)
            .arg("--data-dir")
            .arg(&self.data)
            .env("SKEG_LISTEN_FILE", &listen)
            .env("SKEG_SHARDS", "4")
            .stdout(out.try_clone().expect("the server log"))
            .stderr(out)
            .spawn()
            .expect("start skeg");
        // Held by the guard from here: a failure while waiting still stops it.
        self.child = Some(child);
        let until = Instant::now() + Duration::from_secs(30);
        self.port = loop {
            if let Ok(t) = std::fs::read_to_string(&listen)
                && let Some(p) = t
                    .strip_suffix('\n')
                    .and_then(|l| l.split_whitespace().nth(1))
            {
                break p.parse().expect("a port");
            }
            if let Some(status) = self
                .child
                .as_mut()
                .and_then(|c| c.try_wait().ok().flatten())
            {
                panic!("skeg exited before listening: {status}");
            }
            assert!(Instant::now() < until, "no listen file");
            std::thread::sleep(Duration::from_millis(20));
        };
    }

    /// SIGTERM, as an operator stops it, and how the process ended: on its
    /// own within ten seconds, or killed after them.
    fn stop(&mut self) -> Stopped {
        let stopped = self.stop_child();
        if let Some(log) = &self.log {
            server_log::note(log, &format!("stopped: {stopped:?}"));
        }
        stopped
    }

    fn stop_child(&mut self) -> Stopped {
        let Some(mut c) = self.child.take() else {
            return Stopped::NotRunning;
        };
        let sent = Command::new("kill").arg(c.id().to_string()).status();
        let until = Instant::now() + Duration::from_secs(10);
        while Instant::now() < until {
            if let Ok(Some(status)) = c.try_wait() {
                return match sent {
                    Ok(s) if s.success() => Stopped::Term(status),
                    _ => Stopped::Other(status),
                };
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = c.kill();
        let _ = c.wait();
        Stopped::Forced
    }
}

#[derive(Debug)]
enum Stopped {
    /// Exited after the SIGTERM, with this status.
    Term(std::process::ExitStatus),
    /// Exited, but the SIGTERM was not delivered.
    Other(#[allow(dead_code, reason = "reported through Debug")] std::process::ExitStatus),
    /// Still running ten seconds after the SIGTERM: killed.
    Forced,
    NotRunning,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}

fn binaries() -> Option<(String, String)> {
    match (std::env::var("SKEG_BIN"), std::env::var("SKEG_CLI_BIN")) {
        (Ok(s), Ok(c)) => Some((s, c)),
        _ => {
            assert!(
                std::env::var("SKEG_REQUIRE_SERVER").as_deref() != Ok("1"),
                "SKEG_REQUIRE_SERVER=1: set SKEG_BIN and SKEG_CLI_BIN"
            );
            eprintln!("skipping: set SKEG_BIN and SKEG_CLI_BIN");
            None
        }
    }
}

fn cli(bin: &str, args: &[&str]) {
    let out = Command::new(bin).args(args).output().expect("run skeg-cli");
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn secret(dir: &Path, name: &str, pw: &str) -> String {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.join(name);
    std::fs::write(&p, pw).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
    p.to_str().unwrap().to_owned()
}

fn vec(i: u64) -> Vec<f32> {
    (0..8)
        .map(|j| {
            if j == i % 8 {
                1.0
            } else {
                0.01 * (j + 1) as f32
            }
        })
        .collect()
}

fn meta(lang: &str, year: i64) -> Metadata {
    [
        ("lang".to_owned(), Value::from(lang)),
        ("year".to_owned(), Value::Int(year)),
    ]
    .into()
}

fn ids(hits: &[skeg_client::resp::Hit]) -> Vec<u64> {
    let mut v: Vec<u64> = hits.iter().map(|h| h.id).collect();
    v.sort_unstable();
    v
}

async fn login(port: u16) -> Client {
    let opts = ConnectOptions {
        user: Some(USER.into()),
        password: Some(PASSWORD.into()),
        ..Default::default()
    };
    Client::connect(("127.0.0.1", port), &opts)
        .await
        .expect("login")
}

#[tokio::test]
async fn the_durable_path_survives_a_restart() {
    let Some((bin, cli_bin)) = binaries() else {
        return;
    };
    let root = std::env::temp_dir().join(format!("skeg-rs-live-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("data")).unwrap();
    let store = root.join("auth.kdb");
    let s = store.to_str().unwrap();
    cli(
        &cli_bin,
        &[
            "auth",
            "init",
            "--store",
            s,
            "--admin-user",
            "root",
            "--admin-tenant",
            "ops",
            "--password-file",
            &secret(&root, "root.pw", "live-root-pw-0"),
        ],
    );
    cli(
        &cli_bin,
        &[
            "auth",
            "user",
            "create",
            "--store",
            s,
            "--user",
            USER,
            "--tenant",
            "acme",
            "--password-file",
            &secret(&root, "ana.pw", PASSWORD),
        ],
    );
    let mut srv = Server::start(&bin, &store, &root.join("data"));

    // A strict server refuses a connection without a login.
    match Client::connect(("127.0.0.1", srv.port), &ConnectOptions::default()).await {
        Err(Error::Server(e)) => assert_eq!(e.word, "NOAUTH", "{e}"),
        Err(e) => panic!("refused with {e}"),
        Ok(_) => panic!("an anonymous HELLO was accepted"),
    }

    let spec = IndexSpec {
        dim: 8,
        kind: "tq2".into(),
        backend: Backend::Disk,
        l: None,
        if_not_exists: false,
    };
    let incarnation = {
        let mut c = login(srv.port).await;
        c.capabilities().await.unwrap();
        c.vindex_create("docs", &spec).await.unwrap();
        let info = c.vindex_info("docs").await.unwrap().expect("created");
        assert_eq!(info.text("persistence").as_deref(), Some("durable"));
        for i in 1..=6 {
            c.vset(
                "docs",
                i,
                &vec(i),
                Some(&meta(if i % 2 == 1 { "en" } else { "it" }, 2018 + i as i64)),
            )
            .await
            .unwrap();
        }
        let it = metadata::eq("lang", "it").unwrap();
        let hits = c
            .vsearch(
                "docs",
                &vec(2),
                10,
                &Search {
                    with_payload: true,
                    filter: Some(&it),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(ids(&hits), [2, 4, 6]);
        let recent = metadata::ge("year", 2023).unwrap();
        assert_eq!(
            ids(&c
                .vsearch(
                    "docs",
                    &vec(5),
                    10,
                    &Search {
                        filter: Some(&recent),
                        ..Default::default()
                    }
                )
                .await
                .unwrap()),
            [5, 6]
        );

        c.vset("docs", 3, &vec(7), Some(&meta("it", 2030)))
            .await
            .unwrap();
        assert!(c.vdel("docs", 4).await.unwrap());
        assert_eq!(
            ids(&c
                .vsearch(
                    "docs",
                    &vec(2),
                    10,
                    &Search {
                        filter: Some(&it),
                        ..Default::default()
                    }
                )
                .await
                .unwrap()),
            [2, 3, 6]
        );
        info.text("incarnation").expect("an incarnation")
    };

    let stopped = srv.stop();
    eprintln!("restart: {stopped:?}");
    assert!(
        matches!(stopped, Stopped::Term(s) if s.success()),
        "not a clean SIGTERM stop: {stopped:?}"
    );
    srv.launch();

    let mut c = login(srv.port).await;
    // Read before anything that could create it.
    let info = c
        .vindex_info("docs")
        .await
        .unwrap()
        .expect("the index is there after the restart");
    assert_eq!(
        info.text("incarnation").as_deref(),
        Some(incarnation.as_str()),
        "adopted, not created"
    );
    assert_eq!(c.vget("docs", 3).await.unwrap(), Some(vec(7)));
    assert_eq!(c.vget("docs", 4).await.unwrap(), None);
    assert_eq!(c.vget("docs", 1).await.unwrap(), Some(vec(1)));
    let it = metadata::eq("lang", "it").unwrap();
    let found = c
        .vsearch(
            "docs",
            &vec(3),
            10,
            &Search {
                with_payload: true,
                filter: Some(&it),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(ids(&found), [2, 3, 6]);
    let by_id = |id| {
        found
            .iter()
            .find(|h| h.id == id)
            .unwrap()
            .metadata()
            .unwrap()
    };
    assert_eq!(by_id(3), meta("it", 2030));
    assert_eq!(by_id(2), meta("it", 2020));
    let en = metadata::eq("lang", "en").unwrap();
    assert_eq!(
        ids(&c
            .vsearch(
                "docs",
                &vec(1),
                10,
                &Search {
                    filter: Some(&en),
                    ..Default::default()
                }
            )
            .await
            .unwrap()),
        [1, 5]
    );
    assert!(
        !ids(&c
            .vsearch("docs", &vec(4), 10, &Search::default())
            .await
            .unwrap())
        .contains(&4)
    );

    // A write without metadata leaves the id with none: the old fields stop matching.
    c.vset("docs", 6, &vec(6), None).await.unwrap();
    assert_eq!(
        ids(&c
            .vsearch(
                "docs",
                &vec(2),
                10,
                &Search {
                    filter: Some(&it),
                    ..Default::default()
                }
            )
            .await
            .unwrap()),
        [2, 3]
    );
    let all = c
        .vsearch(
            "docs",
            &vec(6),
            10,
            &Search {
                with_payload: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        all.iter().find(|h| h.id == 6).unwrap().metadata(),
        Some(Metadata::new())
    );
    drop(c);
    drop(srv);
    let _ = std::fs::remove_dir_all(&root);
}
