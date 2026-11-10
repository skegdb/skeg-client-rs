# skeg-client

Async Rust clients for [skeg](https://github.com/skegdb/skeg), tokio-based,
one connection each.

- `resp::Client` speaks RESP3 to the `skeg` server (port `6379` by default):
  login, durable and ephemeral indexes, vectors with metadata, filtered
  search, typed errors.
- `SkegClient` speaks the native binary protocol, version 1 (port `7379`
  under `--protocol native`): KV, and vectors on disk indexes. The native
  wire carries no login, payloads or filters.

```toml
[dependencies]
skeg-client = "0.3"
tokio = { version = "1", features = ["full"] }
```

## Quickstart (RESP3)

```rust
use skeg_client::metadata::{self, Metadata};
use skeg_client::resp::{Backend, Client, ConnectOptions, IndexSpec, Search};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let opts = ConnectOptions {
        user: Some("ana".into()),
        password: Some(std::fs::read_to_string("ana.pw")?.trim_end_matches('\n').into()),
        ..Default::default()
    };
    let mut c = Client::connect("127.0.0.1:6379", &opts).await?;
    c.capabilities().await?; // remembers the server's payload limit

    let spec = IndexSpec { dim: 4, kind: "tq2".into(), backend: Backend::Disk, l: None, if_not_exists: true };
    c.vindex_create("docs", &spec).await?;

    let meta: Metadata = [("lang".to_owned(), "en".into()), ("year".to_owned(), 2024.into())].into();
    c.vset("docs", 1, &[1.0, 0.0, 0.0, 0.0], Some(&meta)).await?;

    let filter = metadata::eq("lang", "en")? & metadata::ge("year", 2020)?;
    let search = Search { with_payload: true, filter: Some(&filter), ..Default::default() };
    for hit in c.vsearch("docs", &[1.0, 0.0, 0.0, 0.0], 10, &search).await? {
        println!("{} {:.4} {:?}", hit.id, hit.score, hit.metadata());
    }
    Ok(())
}
```

## Indexes

A disk index is durable: it survives a restart. A flat index is ephemeral;
a durable flat index is not offered. The metric is cosine. Kinds are `f32`,
`int8`, `binary`, `tq1`, `tq2` and `tq4`; `SKEG.CAPABILITIES` says which
the server offers and their dimension rules.

## Metadata and filters

Metadata is a flat map of field names to keywords or `i64` integers
(`metadata::Value`). Names and keywords are single tokens: no whitespace,
none of `( ) , = < >`, not `AND OR NOT IN BETWEEN EXISTS`, and a keyword
that reads as an integer must be passed as `Value::Int`. Anything else is
refused before sending; there is no escaping. A write replaces the vector
and its metadata together; without metadata the id has none afterwards.
`vset_raw` sends an opaque payload as given; with `None` the id keeps the
payload it had.

Filters are built from the same rules: `eq`, `gt`, `ge`, `lt`, `le`,
`between`, `in_`, `exists`, combined with `&`, `|` and `!`.
`Filter::raw` sends a clause unchecked.

## Errors (RESP3)

`resp::Error::Server` carries a `ServerError`: the first word of the line
(`ERR`, `BACKPRESSURE`, `NOAUTH`, `WRONGPASS`, ...), the bracketed code
after it when the server sent one (`NOT_FOUND`, `DIM_MISMATCH`, ...), and
the whole line. `retryable()` is true for `BACKPRESSURE` and `RATELIMITED`
only. Nothing reads the reason text. `Error::Timeout` means no complete
reply in time: the command may have been applied, the connection is closed,
and nothing is resent. `Error::Invalid` is a request refused before sending.

## Native protocol v1

```rust
use skeg_client::{SkegClient, VectorBackend, VectorKind};

let mut c = SkegClient::connect("127.0.0.1:7379").await?;
c.set(b"hello", b"world").await?;
c.vindex_create("docs", 1024, VectorKind::Int8, VectorBackend::DiskVamana).await?;
c.vset("docs", 1, &vec![0.0; 1024]).await?;
let hits = c.vsearch("docs", &vec![0.0; 1024], 10).await?;
```

Native v1 creates disk indexes only, and the disk backend builds `int8`
(and TurboQuant, which v1 cannot name): an f32 or binary disk index is
refused by the server. A reply in another frame version is rejected as
`VersionMismatch`.

## Conformance

`tests/conformance.rs` runs the server's native case file through
`SkegClient`. The file is vendored in `tests/conformance/`, copied from one
server commit by `scripts/sync_conformance.py`, which records the commit and
the file's sha256 in `PROVENANCE.json`; the test refuses a file that differs.

```sh
SKEG_BIN=/path/to/skeg cargo test --test conformance
```

Without `SKEG_BIN` the test skips, unless `SKEG_REQUIRE_SERVER=1`. `wire_only`
cases are skipped by design; native v2 cases, and the v1 cases that need
their state, are counted as not driven.

## License

Apache-2.0. See [`LICENSE`](LICENSE).
