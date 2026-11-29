# Skeg Rust client guide

Async Rust clients for [Skeg](https://github.com/skegdb/skeg). Use
`resp::Client` to work with keys, vectors, metadata and filters over RESP3.

## Install

The example uses Rust 1.88 or later, `skeg-client` 0.3.0 and a Skeg 0.8
server. Install the server from the [Skeg releases](https://github.com/skegdb/skeg/releases)
and make `skeg` available on `PATH`. Create a Rust application in a new
directory.

```sh
cargo new --bin skeg-search
cd skeg-search
```

Add these entries under `[dependencies]` in `Cargo.toml`.

```toml
skeg-client = "=0.3.0"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Run a filtered vector search

In one terminal, start a local Skeg server on a fresh store. This example
uses loopback access and requires no login. If port 6379 is already in
use, choose another port and use it in `Client::connect` below.

```sh
data_dir=$(mktemp -d "${TMPDIR:-/tmp}/skeg-rust.XXXXXX")
printf 'Example store: %s\n' "$data_dir"
SKEG_SHARDS=1 skeg --data-dir "$data_dir" --addr 127.0.0.1:6379 --protocol resp3
```

In a second terminal, open the project and save the following program as
`src/main.rs`. It writes two vectors with different `lang` values and
filters the search to English rows.

```rust
use skeg_client::metadata::{self, Metadata};
use skeg_client::resp::{Backend, Client, ConnectOptions, IndexSpec, Search};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut client = Client::connect("127.0.0.1:6379", &ConnectOptions::default()).await?;
    let spec = IndexSpec {
        dim: 4,
        kind: "tq2".into(),
        backend: Backend::Disk,
        l: None,
        if_not_exists: true,
    };
    client.vindex_create("docs", &spec).await?;

    let english: Metadata = [("lang".into(), "en".into())].into();
    let italian: Metadata = [("lang".into(), "it".into())].into();
    client
        .vset("docs", 1, &[1.0, 0.0, 0.0, 0.0], Some(&english))
        .await?;
    client
        .vset("docs", 2, &[0.0, 1.0, 0.0, 0.0], Some(&italian))
        .await?;

    let filter = metadata::eq("lang", "en")?;
    let search = Search {
        filter: Some(&filter),
        ..Search::default()
    };
    let hits = client
        .vsearch("docs", &[0.0, 1.0, 0.0, 0.0], 1, &search)
        .await?;
    for hit in hits {
        println!("{}", hit.id);
    }
    Ok(())
}
```

Run `cargo run`. The program prints `1`. The query equals vector `2`, and
the `lang` filter excludes that row. When finished, stop the server with
Ctrl+C before removing the scratch directory.

For a server that requires a login, set `user` and `password` in
`ConnectOptions`. See the [authenticated example](../examples/resp3.rs),
which reads the password from a file.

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

`SkegClient` connects to a server started with `--protocol native`, on
port 7379 by default. It supports keys and basic vector operations. Use
`resp::Client` for logins, payloads and filters.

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

Apache-2.0. See [`LICENSE`](../LICENSE).
