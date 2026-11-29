//! The RESP3 client: the whole 0.8 path, authenticated, with metadata and
//! filters. One connection, one command at a time.
//!
//! Errors carry the server's first word and its bracketed code
//! (`ERR [NOT_FOUND] ...`), never a reading of the reason. A reply that does
//! not arrive in time leaves the outcome unknown: the connection is closed
//! and nothing is resent.

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use skeg_resp3::{Frame, FrameDecoder, ProtoVersion, encode_frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, ToSocketAddrs};

use crate::metadata::{self, Filter, InvalidToken, Metadata};

/// First words that mean "the same request may succeed later". Any other
/// word, known or not, is permanent.
pub const RETRYABLE_WORDS: &[&str] = &["BACKPRESSURE", "RATELIMITED"];

/// An error line from the server: `WORD [CODE] reason`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerError {
    /// The first word: `ERR`, `BACKPRESSURE`, `NOAUTH`, `WRONGPASS`, ...
    pub word: String,
    /// The bracketed code after it, `None` where the server sent none.
    pub code: Option<String>,
    /// The whole line as sent.
    pub line: String,
}

impl ServerError {
    /// Parses `line`; the reason is kept in `line` and never read.
    #[must_use]
    pub fn parse(line: &str) -> Self {
        let (word, rest) = line.split_once(' ').unwrap_or((line, ""));
        let code = rest
            .strip_prefix('[')
            .and_then(|r| r.split_once("] "))
            .map(|(c, _)| c)
            .filter(|c| {
                let mut chars = c.chars();
                c.len() <= 32
                    && chars.next().is_some_and(|f| f.is_ascii_uppercase())
                    && chars.all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_')
            })
            .map(str::to_owned);
        Self {
            word: word.to_owned(),
            code,
            line: line.to_owned(),
        }
    }

    /// Decided by the first word alone.
    #[must_use]
    pub fn retryable(&self) -> bool {
        RETRYABLE_WORDS.contains(&self.word.as_str())
    }
}

impl std::fmt::Display for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.line)
    }
}

/// Error of a RESP3 call.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// No complete reply in time: the command may or may not have been
    /// applied. The connection is closed.
    #[error("no complete reply within {0:?}; the outcome is unknown")]
    Timeout(Duration),
    #[error("connection closed")]
    Closed,
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("server error: {0}")]
    Server(ServerError),
    /// Refused before anything was sent.
    #[error("invalid request: {0}")]
    Invalid(String),
}

impl From<InvalidToken> for Error {
    fn from(e: InvalidToken) -> Self {
        Self::Invalid(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// How to connect.
#[derive(Clone)]
pub struct ConnectOptions {
    /// Log in with `HELLO 3 AUTH user password`.
    pub user: Option<String>,
    pub password: Option<String>,
    /// For the connection and for each reply.
    pub timeout: Duration,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self {
            user: None,
            password: None,
            timeout: Duration::from_secs(5),
        }
    }
}

impl std::fmt::Debug for ConnectOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectOptions")
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// `SKEG.VINDEX.CREATE`. A disk index is durable; a flat one ephemeral.
/// The metric is cosine: there is no other in 0.8.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexSpec {
    pub dim: u32,
    /// `f32`, `int8`, `binary`, `tq1`, `tq2` or `tq4`.
    pub kind: String,
    pub backend: Backend,
    /// The disk search list; `None` takes the server's.
    pub l: Option<u32>,
    pub if_not_exists: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    /// Durable: survives a restart.
    Disk,
    /// Ephemeral: a durable flat index is not offered.
    Flat,
}

/// One search hit.
#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    pub id: u64,
    pub score: f64,
    /// With `with_payload`; `None` for a vector stored without one.
    pub payload: Option<Bytes>,
}

impl Hit {
    /// The payload's fields as the server indexes them.
    #[must_use]
    pub fn metadata(&self) -> Option<Metadata> {
        self.payload.as_deref().map(metadata::decode)
    }
}

/// `SKEG.VSEARCH` options.
#[derive(Debug, Clone, Default)]
pub struct Search<'a> {
    /// The search list; 0 takes the server's.
    pub l: u32,
    pub with_payload: bool,
    pub filter: Option<&'a Filter>,
}

/// What `SKEG.VINDEX.INFO` says, field by field.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexInfo(pub BTreeMap<String, Frame>);

impl IndexInfo {
    /// A text field.
    #[must_use]
    pub fn text(&self, field: &str) -> Option<String> {
        match self.0.get(field)? {
            Frame::Bulk(b) => Some(String::from_utf8_lossy(b).into_owned()),
            Frame::Simple(s) => Some(s.clone()),
            _ => None,
        }
    }

    /// An integer field.
    #[must_use]
    pub fn int(&self, field: &str) -> Option<i64> {
        match self.0.get(field)? {
            Frame::Integer(n) => Some(*n),
            _ => None,
        }
    }
}

/// A connection.
pub struct Client {
    stream: Option<TcpStream>,
    decoder: FrameDecoder,
    timeout: Duration,
    /// `payload_max_bytes` from the last `capabilities()`; `None` is unknown.
    payload_max: Option<usize>,
}

impl Client {
    /// Connects and negotiates RESP3, logging in when `options` carry a user.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for a user without a password or the reverse;
    /// [`Error::Server`] when HELLO is refused (`NOAUTH`, `WRONGPASS`); I/O.
    pub async fn connect(addr: impl ToSocketAddrs, options: &ConnectOptions) -> Result<Self> {
        let auth = match (&options.user, &options.password) {
            (None, None) => None,
            (Some(u), Some(p)) if !u.is_empty() && !p.is_empty() => {
                Some((u.as_bytes(), p.as_bytes()))
            }
            _ => {
                return Err(Error::Invalid(
                    "a user needs a password, and a password a user".into(),
                ));
            }
        };
        let stream = tokio::time::timeout(options.timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| Error::Timeout(options.timeout))??;
        stream.set_nodelay(true)?;
        let mut c = Self {
            stream: Some(stream),
            decoder: FrameDecoder::new(),
            timeout: options.timeout,
            payload_max: None,
        };
        let mut hello: Vec<&[u8]> = vec![b"HELLO", b"3"];
        if let Some((u, p)) = auth {
            hello.extend([b"AUTH".as_slice(), u, p]);
        }
        c.call(&hello).await?;
        Ok(c)
    }

    /// Sends one command and reads its reply. An error frame is
    /// [`Error::Server`]; the connection stays usable after it.
    ///
    /// The stream is taken out of the client for the call and put back only
    /// once a whole reply has been read. A call that fails, times out, or is
    /// dropped before its reply leaves the client without a stream: every
    /// later call is [`Error::Closed`], and nothing more is sent on a
    /// connection whose next reply belongs to another request.
    ///
    /// # Errors
    ///
    /// [`Error::Server`], [`Error::Timeout`] (connection closed), I/O.
    pub async fn call(&mut self, args: &[&[u8]]) -> Result<Frame> {
        let frame = Frame::Array(
            args.iter()
                .map(|a| Frame::Bulk(Bytes::copy_from_slice(a)))
                .collect(),
        );
        let mut out = BytesMut::new();
        encode_frame(&frame, ProtoVersion::Resp3, &mut out);
        let mut stream = self.stream.take().ok_or(Error::Closed)?;
        let timeout = self.timeout;
        let reply = tokio::time::timeout(timeout, round_trip(&mut stream, &mut self.decoder, &out))
            .await
            .map_err(|_| Error::Timeout(timeout))??;
        self.stream = Some(stream);
        match reply {
            Frame::Error(line) => Err(Error::Server(ServerError::parse(&line))),
            Frame::BlobError { code, message } => Err(Error::Server(ServerError::parse(&format!(
                "{code} {message}"
            )))),
            f => Ok(f),
        }
    }

    /// `SKEG.CAPABILITIES`, as the server's map. Remembers the announced
    /// `payload_max_bytes`, which later writes with metadata are checked
    /// against before sending.
    ///
    /// # Errors
    ///
    /// As [`call`](Self::call); [`Error::Protocol`] for a reply that is not a map.
    pub async fn capabilities(&mut self) -> Result<BTreeMap<String, Frame>> {
        let caps = map(self.call(&[b"SKEG.CAPABILITIES"]).await?)?;
        let limits = caps
            .get("limits")
            .cloned()
            .map(map)
            .transpose()?
            .unwrap_or_default();
        self.payload_max = match limits.get("payload_max_bytes") {
            Some(Frame::Integer(n)) => usize::try_from(*n).ok(),
            _ => None,
        };
        Ok(caps)
    }

    /// `SKEG.VINDEX.CREATE name dim KIND k BACKEND b PERSISTENCE p [L n] [IFNOTEXISTS]`.
    ///
    /// # Errors
    ///
    /// As [`call`](Self::call).
    pub async fn vindex_create(&mut self, name: &str, spec: &IndexSpec) -> Result<()> {
        let dim = spec.dim.to_string();
        let (backend, persistence): (&[u8], &[u8]) = match spec.backend {
            Backend::Disk => (b"disk", b"durable"),
            Backend::Flat => (b"flat", b"ephemeral"),
        };
        let l = spec.l.map(|l| l.to_string());
        let mut args: Vec<&[u8]> = vec![
            b"SKEG.VINDEX.CREATE",
            name.as_bytes(),
            dim.as_bytes(),
            b"KIND",
            spec.kind.as_bytes(),
            b"BACKEND",
            backend,
            b"PERSISTENCE",
            persistence,
        ];
        if let Some(l) = &l {
            args.extend([b"L".as_slice(), l.as_bytes()]);
        }
        if spec.if_not_exists {
            args.push(b"IFNOTEXISTS");
        }
        ok(self.call(&args).await?)
    }

    /// `SKEG.VINDEX.INFO`; `None` when the server answers `NOT_FOUND`.
    ///
    /// # Errors
    ///
    /// As [`call`](Self::call), any other refusal included.
    pub async fn vindex_info(&mut self, name: &str) -> Result<Option<IndexInfo>> {
        match self.call(&[b"SKEG.VINDEX.INFO", name.as_bytes()]).await {
            Ok(f) => Ok(Some(IndexInfo(map(f)?))),
            Err(Error::Server(e)) if e.code.as_deref() == Some("NOT_FOUND") => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// `SKEG.VINDEX.DROP`.
    ///
    /// # Errors
    ///
    /// As [`call`](Self::call).
    pub async fn vindex_drop(&mut self, name: &str) -> Result<()> {
        ok(self.call(&[b"SKEG.VINDEX.DROP", name.as_bytes()]).await?)
    }

    /// `SKEG.VSET` with `metadata` as its payload. The write replaces the
    /// vector and its metadata together: without metadata it has none. The
    /// payload is always sent, empty without metadata, since a VSET without
    /// one keeps the payload the id already had. Metadata over the announced
    /// `payload_max_bytes` is refused here.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for metadata that cannot be carried, before sending;
    /// as [`call`](Self::call).
    pub async fn vset(
        &mut self,
        name: &str,
        id: u64,
        vector: &[f32],
        metadata: Option<&Metadata>,
    ) -> Result<()> {
        let payload = match metadata {
            Some(m) if !m.is_empty() => metadata::encode(m)?,
            _ => Vec::new(),
        };
        if let Some(max) = self.payload_max
            && payload.len() > max
        {
            return Err(Error::Invalid(format!(
                "metadata of {} bytes over the server's payload_max_bytes {max}",
                payload.len()
            )));
        }
        self.vset_raw(name, id, vector, Some(&payload)).await
    }

    /// `SKEG.VSET` with an opaque payload, sent as given. `None` sends no
    /// PAYLOAD and the id keeps the payload it had; `Some(b"")` stores an
    /// empty one in its place.
    ///
    /// # Errors
    ///
    /// As [`call`](Self::call).
    pub async fn vset_raw(
        &mut self,
        name: &str,
        id: u64,
        vector: &[f32],
        payload: Option<&[u8]>,
    ) -> Result<()> {
        let id = id.to_string();
        let v = pack(vector);
        let mut args: Vec<&[u8]> = vec![b"SKEG.VSET", name.as_bytes(), id.as_bytes(), &v];
        if let Some(p) = payload {
            args.extend([b"PAYLOAD".as_slice(), p]);
        }
        ok(self.call(&args).await?)
    }

    /// `SKEG.VGET`: the stored vector, `None` when absent.
    ///
    /// # Errors
    ///
    /// As [`call`](Self::call); [`Error::Protocol`] for a reply that is not f32s.
    pub async fn vget(&mut self, name: &str, id: u64) -> Result<Option<Vec<f32>>> {
        let id = id.to_string();
        match self
            .call(&[b"SKEG.VGET", name.as_bytes(), id.as_bytes()])
            .await?
        {
            Frame::Null => Ok(None),
            Frame::Bulk(b) if !b.is_empty() && b.len() % 4 == 0 => Ok(Some(
                b.as_chunks::<4>()
                    .0
                    .iter()
                    .map(|c| f32::from_le_bytes(*c))
                    .collect(),
            )),
            other => Err(Error::Protocol(format!("VGET answered {other:?}"))),
        }
    }

    /// `SKEG.VDEL`: whether the id was there.
    ///
    /// # Errors
    ///
    /// As [`call`](Self::call).
    pub async fn vdel(&mut self, name: &str, id: u64) -> Result<bool> {
        let id = id.to_string();
        match self
            .call(&[b"SKEG.VDEL", name.as_bytes(), id.as_bytes()])
            .await?
        {
            Frame::Integer(n @ (0 | 1)) => Ok(n == 1),
            other => Err(Error::Protocol(format!("VDEL answered {other:?}"))),
        }
    }

    /// `SKEG.VSEARCH`: hits in the server's order.
    ///
    /// # Errors
    ///
    /// As [`call`](Self::call); [`Error::Protocol`] for a malformed reply.
    pub async fn vsearch(
        &mut self,
        name: &str,
        query: &[f32],
        k: u32,
        opts: &Search<'_>,
    ) -> Result<Vec<Hit>> {
        let k = k.to_string();
        let l = opts.l.to_string();
        let q = pack(query);
        let filter = opts.filter.map(|f| f.as_str().as_bytes().to_vec());
        let mut args: Vec<&[u8]> = vec![
            b"SKEG.VSEARCH",
            name.as_bytes(),
            k.as_bytes(),
            l.as_bytes(),
            &q,
        ];
        if opts.with_payload {
            args.push(b"WITHPAYLOAD");
        }
        if let Some(f) = &filter {
            args.extend([b"FILTER".as_slice(), f]);
        }
        hits(self.call(&args).await?, opts.with_payload)
    }
}

/// Writes `request` and reads one whole reply, pushes skipped.
async fn round_trip(
    stream: &mut TcpStream,
    decoder: &mut FrameDecoder,
    request: &[u8],
) -> Result<Frame> {
    stream.write_all(request).await?;
    loop {
        if let Some(f) = decoder
            .decode()
            .map_err(|e| Error::Protocol(e.to_string()))?
        {
            if matches!(f, Frame::Push(_)) {
                continue;
            }
            return Ok(f);
        }
        // Into the decoder's own buffer: no copy, and no 64 KiB array in
        // every future that awaits a reply.
        let buf = decoder.buf_mut();
        buf.reserve(64 * 1024);
        if stream.read_buf(buf).await? == 0 {
            return Err(Error::Closed);
        }
    }
}

fn pack(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

fn ok(f: Frame) -> Result<()> {
    match f {
        Frame::Simple(s) if s == "OK" => Ok(()),
        other => Err(Error::Protocol(format!("expected OK, got {other:?}"))),
    }
}

fn text(f: &Frame) -> Option<String> {
    match f {
        Frame::Bulk(b) => Some(String::from_utf8_lossy(b).into_owned()),
        Frame::Simple(s) => Some(s.clone()),
        _ => None,
    }
}

/// A map reply; RESP2's flat array of pairs too.
fn map(f: Frame) -> Result<BTreeMap<String, Frame>> {
    let pairs: Vec<(Frame, Frame)> = match f {
        Frame::Map(p) => p,
        Frame::Array(a) if a.len() % 2 == 0 => {
            let mut it = a.into_iter();
            std::iter::from_fn(|| Some((it.next()?, it.next()?))).collect()
        }
        other => return Err(Error::Protocol(format!("expected a map, got {other:?}"))),
    };
    pairs
        .into_iter()
        .map(|(k, v)| {
            text(&k)
                .map(|k| (k, v))
                .ok_or_else(|| Error::Protocol("a map key that is not text".into()))
        })
        .collect()
}

fn hits(f: Frame, with_payload: bool) -> Result<Vec<Hit>> {
    let Frame::Array(items) = f else {
        return Err(Error::Protocol(format!("VSEARCH answered {f:?}")));
    };
    let stride = if with_payload { 3 } else { 2 };
    if items.len() % stride != 0 {
        return Err(Error::Protocol(format!(
            "VSEARCH reply of {} items, not a multiple of {stride}",
            items.len()
        )));
    }
    items
        .chunks(stride)
        .map(|c| {
            let id = text(&c[0])
                .and_then(|t| t.parse::<u64>().ok())
                .ok_or_else(|| Error::Protocol(format!("hit id {:?}", c[0])))?;
            let score = match &c[1] {
                Frame::Double(d) => Some(*d),
                f => text(f).and_then(|t| t.parse::<f64>().ok()),
            }
            .filter(|d| d.is_finite())
            .ok_or_else(|| Error::Protocol(format!("hit score {:?}", c[1])))?;
            let payload = match c.get(2) {
                None | Some(Frame::Null) => None,
                Some(Frame::Bulk(b)) => Some(b.clone()),
                Some(other) => return Err(Error::Protocol(format!("hit payload {other:?}"))),
            };
            Ok(Hit { id, score, payload })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn an_error_line_gives_its_word_and_code() {
        let cases = [
            (
                "ERR [NOT_FOUND] vindex 'x' not found",
                "ERR",
                Some("NOT_FOUND"),
                false,
            ),
            (
                "BACKPRESSURE [BUSY] vsearch queue is full",
                "BACKPRESSURE",
                Some("BUSY"),
                true,
            ),
            ("RATELIMITED tenant rate", "RATELIMITED", None, true),
            ("ERR wrong number of arguments", "ERR", None, false),
            ("ERR [lower] x", "ERR", None, false),
            ("ERR [NOT_FOUND]x", "ERR", None, false),
            ("ERR x [NOT_FOUND] y", "ERR", None, false),
            ("SOMEWORD [BUSY] x", "SOMEWORD", Some("BUSY"), false),
            ("ERR", "ERR", None, false),
        ];
        for (line, word, code, retry) in cases {
            let e = ServerError::parse(line);
            assert_eq!(
                (e.word.as_str(), e.code.as_deref(), e.retryable()),
                (word, code, retry),
                "{line}"
            );
            assert_eq!(e.line, line);
        }
        let long = format!("ERR [{}] x", "A".repeat(33));
        assert_eq!(ServerError::parse(&long).code, None);
    }

    #[test]
    fn options_never_print_the_password() {
        let o = ConnectOptions {
            user: Some("ana".into()),
            password: Some("s3cret".into()),
            ..Default::default()
        };
        assert!(!format!("{o:?}").contains("s3cret"));
    }

    /// A peer that answers each request with the next canned reply and keeps
    /// what it was sent.
    async fn peer(
        replies: Vec<&'static [u8]>,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<Vec<Frame>>) {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let mut dec = FrameDecoder::new();
            let mut seen = Vec::new();
            let mut buf = [0u8; 4096];
            for r in replies {
                let f = loop {
                    if let Some(f) = dec.decode().unwrap() {
                        break f;
                    }
                    let n = s.read(&mut buf).await.unwrap();
                    if n == 0 {
                        return seen;
                    }
                    dec.feed(&buf[..n]);
                };
                seen.push(f);
                s.write_all(r).await.unwrap();
            }
            // Out of replies: hold the connection, silent, until the client
            // closes it.
            while s.read(&mut buf).await.unwrap_or(0) > 0 {}
            seen
        });
        (addr, task)
    }

    fn args(f: &Frame) -> Vec<Vec<u8>> {
        let Frame::Array(a) = f else { panic!("{f:?}") };
        a.iter()
            .map(|x| match x {
                Frame::Bulk(b) => b.to_vec(),
                _ => panic!(),
            })
            .collect()
    }

    #[tokio::test]
    async fn the_path_goes_out_as_the_server_reads_it() {
        let (addr, task) = peer(vec![
            b"%0\r\n",
            b"%1\r\n+limits\r\n%1\r\n+payload_max_bytes\r\n:11\r\n",
            b"+OK\r\n",
            b"*3\r\n$1\r\n7\r\n,0.5\r\n$7\r\nlang=en\r\n",
            b"-ERR [NOT_FOUND] vindex 'docs' not found\r\n",
        ])
        .await;
        let opts = ConnectOptions {
            user: Some("ana".into()),
            password: Some("pw".into()),
            ..Default::default()
        };
        let mut c = Client::connect(addr, &opts).await.unwrap();
        c.capabilities().await.unwrap();
        let m: Metadata = [("lang".to_owned(), "en".into())].into_iter().collect();
        c.vset("docs", 7, &[1.0, 0.0], Some(&m)).await.unwrap();
        let too_big: Metadata = [("lang".to_owned(), "english".into())]
            .into_iter()
            .collect();
        assert!(matches!(
            c.vset("docs", 8, &[1.0, 0.0], Some(&too_big)).await,
            Err(Error::Invalid(_))
        ));
        let f = metadata::eq("lang", "en").unwrap();
        let hits = c
            .vsearch(
                "docs",
                &[1.0, 0.0],
                5,
                &Search {
                    with_payload: true,
                    filter: Some(&f),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id, 7);
        assert_eq!(hits[0].metadata().unwrap(), m);
        assert_eq!(c.vindex_info("docs").await.unwrap(), None);
        drop(c);
        let sent = task.await.unwrap();
        assert_eq!(
            args(&sent[0]),
            [
                b"HELLO".to_vec(),
                b"3".to_vec(),
                b"AUTH".to_vec(),
                b"ana".to_vec(),
                b"pw".to_vec()
            ]
        );
        assert_eq!(
            args(&sent[2])[4..],
            [b"PAYLOAD".to_vec(), b"lang=en".to_vec()]
        );
        let search = args(&sent[3]);
        assert_eq!(
            search[5..],
            [
                b"WITHPAYLOAD".to_vec(),
                b"FILTER".to_vec(),
                b"lang = en".to_vec()
            ]
        );
        assert_eq!(sent.len(), 5, "the refused metadata sent nothing");
    }

    /// Without PAYLOAD the server keeps the payload the id already had, so a
    /// write without metadata sends an empty one, and an empty raw payload is
    /// sent as given; only `vset_raw(.., None)` leaves the payload out.
    #[tokio::test]
    async fn a_write_without_metadata_replaces_the_old_metadata() {
        let (addr, task) = peer(vec![
            b"%0\r\n", b"+OK\r\n", b"+OK\r\n", b"+OK\r\n", b"+OK\r\n",
        ])
        .await;
        let mut c = Client::connect(addr, &ConnectOptions::default())
            .await
            .unwrap();
        c.vset("docs", 1, &[1.0, 0.0], None).await.unwrap();
        c.vset("docs", 2, &[1.0, 0.0], Some(&Metadata::new()))
            .await
            .unwrap();
        c.vset_raw("docs", 3, &[1.0, 0.0], Some(b"")).await.unwrap();
        c.vset_raw("docs", 4, &[1.0, 0.0], None).await.unwrap();
        drop(c);
        let sent = task.await.unwrap();
        for f in &sent[1..4] {
            assert_eq!(args(f)[4..], [b"PAYLOAD".to_vec(), Vec::new()]);
        }
        assert_eq!(args(&sent[4]).len(), 4, "None leaves PAYLOAD out");
    }

    #[tokio::test]
    async fn a_refused_login_is_a_server_error() {
        let (addr, _task) = peer(vec![b"-WRONGPASS invalid username-password pair\r\n"]).await;
        let opts = ConnectOptions {
            user: Some("ana".into()),
            password: Some("s3cret".into()),
            ..Default::default()
        };
        let Err(Error::Server(e)) = Client::connect(addr, &opts).await else {
            panic!("refused")
        };
        assert_eq!(e.word, "WRONGPASS");
        assert!(!e.line.contains("s3cret"));
    }

    /// A call abandoned after its request went out leaves a reply in flight:
    /// the connection is unusable from then on, and nothing more is sent on it.
    #[tokio::test]
    async fn a_cancelled_call_closes_the_connection_and_sends_nothing_more() {
        use tokio::sync::{Notify, oneshot};
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (got_a, a_seen) = oneshot::channel();
        let release = std::sync::Arc::new(Notify::new());
        let go = release.clone();
        let peer = tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let mut dec = FrameDecoder::new();
            let mut seen = Vec::new();
            let mut got_a = Some(got_a);
            let mut buf = [0u8; 4096];
            loop {
                while let Some(f) = dec.decode().unwrap() {
                    seen.push(args(&f));
                    if seen.len() == 1 {
                        s.write_all(b"%0\r\n").await.unwrap();
                    } else if seen.len() == 2 {
                        got_a.take().unwrap().send(()).unwrap();
                        go.notified().await;
                        let _ = s.write_all(b"+A\r\n").await;
                    } else {
                        let _ = s.write_all(b"+B\r\n").await;
                    }
                }
                match s.read(&mut buf).await {
                    Ok(0) | Err(_) => return seen,
                    Ok(n) => dec.feed(&buf[..n]),
                }
            }
        });
        let mut c = Client::connect(addr, &ConnectOptions::default())
            .await
            .unwrap();
        {
            let call = c.call(&[b"ECHO", b"A"]);
            tokio::pin!(call);
            tokio::select! {
                r = &mut call => panic!("A answered before the peer let it: {r:?}"),
                r = a_seen => r.unwrap(),
            }
        }
        release.notify_one();
        let b = c.call(&[b"ECHO", b"B"]).await;
        assert!(matches!(b, Err(Error::Closed)), "{b:?}");
        drop(c);
        let seen = peer.await.unwrap();
        assert_eq!(seen.len(), 2, "B was sent on the connection: {seen:?}");
        assert_eq!(seen[1], [b"ECHO".to_vec(), b"A".to_vec()]);
    }

    #[tokio::test]
    async fn a_late_reply_is_unknown_and_closes_the_connection() {
        let (addr, _task) = peer(vec![b"%0\r\n"]).await;
        let opts = ConnectOptions {
            timeout: Duration::from_millis(200),
            ..Default::default()
        };
        let mut c = Client::connect(addr, &opts).await.unwrap();
        assert!(matches!(c.vdel("docs", 1).await, Err(Error::Timeout(_))));
        assert!(matches!(c.vdel("docs", 1).await, Err(Error::Closed)));
    }
}
