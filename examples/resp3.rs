use skeg_client::metadata::{self, Metadata};
use skeg_client::resp::{Backend, Client, ConnectOptions, IndexSpec, Search};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let opts = ConnectOptions {
        user: Some("ana".into()),
        password: Some(
            std::fs::read_to_string("ana.pw")?
                .trim_end_matches('\n')
                .into(),
        ),
        ..Default::default()
    };
    let mut c = Client::connect("127.0.0.1:6379", &opts).await?;
    c.capabilities().await?; // remembers the server's payload limit

    let spec = IndexSpec {
        dim: 4,
        kind: "tq2".into(),
        backend: Backend::Disk,
        l: None,
        if_not_exists: true,
    };
    c.vindex_create("docs", &spec).await?;

    let meta: Metadata = [
        ("lang".to_owned(), "en".into()),
        ("year".to_owned(), 2024.into()),
    ]
    .into();
    c.vset("docs", 1, &[1.0, 0.0, 0.0, 0.0], Some(&meta))
        .await?;

    let filter = metadata::eq("lang", "en")? & metadata::ge("year", 2020)?;
    let search = Search {
        with_payload: true,
        filter: Some(&filter),
        ..Default::default()
    };
    for hit in c
        .vsearch("docs", &[1.0, 0.0, 0.0, 0.0], 10, &search)
        .await?
    {
        println!("{} {:.4} {:?}", hit.id, hit.score, hit.metadata());
    }
    Ok(())
}
