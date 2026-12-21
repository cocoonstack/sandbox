//! Wire protocol: newline-delimited JSON frames, RPCs back to back on one connection, binary payloads as base64.

use std::borrow::Cow;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt,
};

/// Every client rejects a larger frame, and the cap keeps a malformed peer from OOMing us.
pub const MAX_FRAME: usize = 8 * 1024 * 1024;

/// Read size for exec, pty and session output.
pub const READ_CHUNK: usize = 32 * 1024;
/// Chunk size for bulk streams; stays under MAX_FRAME after base64.
pub const BULK_CHUNK: usize = 256 * 1024;

const DATA_FRAME_HEAD: &[u8] = b"{\"v\":1,\"op\":\"data\",\"data\":\"";
const STDIN_FRAME_HEAD: &[u8] = b"{\"v\":1,\"op\":\"stdin\",\"data\":\"";
const CHUNK_FRAME_PRE: &[u8] = b"{\"type\":\"";
const CHUNK_FRAME_MID: &[u8] = b"\",\"data\":\"";
const CHUNK_FRAME_END: &[u8] = b"\"}\n";

/// Client → server frames; unknown JSON fields are ignored, which is forward compatibility.
#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    Exec(ExecReq),
    Info,
    Ps,
    Kill {
        pid: u32,
        #[serde(default)]
        signal: Option<i32>,
    },
    Attach {
        pid: u32,
    },
    Logs {
        pid: u32,
    },
    SessionCreate {
        #[serde(default)]
        id: Option<String>,
        #[serde(default)]
        cwd: Option<String>,
        #[serde(default)]
        env: HashMap<String, String>,
    },
    SessionList,
    SessionRm {
        id: String,
    },
    Stdin {
        #[serde(with = "b64")]
        data: Vec<u8>,
    },
    StdinClose,
    FsWrite {
        path: String,
        #[serde(default)]
        mode: Option<u32>,
    },
    FsRead {
        path: String,
    },
    FsList {
        path: String,
    },
    FsStat {
        path: String,
    },
    FsMkdir {
        path: String,
        #[serde(default)]
        parents: bool,
    },
    FsRm {
        path: String,
        #[serde(default)]
        recursive: bool,
    },
    FsRename {
        from: String,
        to: String,
    },
    FsPush {
        dest: String,
    },
    FsPull {
        path: String,
    },
    FsFind {
        path: String,
        pattern: String,
        #[serde(default)]
        glob: Option<String>,
    },
    FsReplace {
        files: Vec<String>,
        pattern: String,
        replacement: String,
    },
    FsWatch {
        path: String,
        #[serde(default)]
        recursive: bool,
    },
    PtyOpen(PtyReq),
    PtyResize {
        pid: u32,
        cols: u16,
        rows: u16,
    },
    PortForward {
        port: u16,
    },
    GitClone {
        url: String,
        path: String,
        #[serde(default)]
        branch: Option<String>,
        #[serde(default)]
        depth: Option<u32>,
        #[serde(default)]
        auth: Option<String>,
    },
    GitStatus {
        path: String,
    },
    GitAdd {
        path: String,
        files: Vec<String>,
    },
    GitCommit {
        path: String,
        message: String,
        author: String,
    },
    GitPush {
        path: String,
        #[serde(default)]
        auth: Option<String>,
    },
    GitPull {
        path: String,
        #[serde(default)]
        auth: Option<String>,
    },
    GitBranch {
        path: String,
        action: GitBranchOp,
        #[serde(default)]
        name: Option<String>,
    },
    LspStart {
        language: String,
        #[serde(default)]
        root: Option<String>,
    },
    LspRequest {
        server_id: String,
    },
    LspStop {
        server_id: String,
    },
    TunUp,
    TunDown,
    Resume {
        unix_ms: u64,
    },
    Data {
        #[serde(with = "b64")]
        data: Vec<u8>,
    },
    DataEnd,
}

impl Request {
    /// Reports whether the frame feeds the RPC in flight instead of opening one.
    pub fn is_continuation(&self) -> bool {
        matches!(
            self,
            Request::Stdin { .. } | Request::StdinClose | Request::Data { .. } | Request::DataEnd
        )
    }
}

#[derive(Debug, Deserialize)]
pub struct ExecReq {
    pub argv: Vec<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub detach: bool,
    /// When set, run inside the named persistent shell session instead of a fresh process.
    #[serde(default)]
    pub session: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct PtyReq {
    pub cols: u16,
    pub rows: u16,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub user: Option<String>,
}

/// Server → client frames.
#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Response {
    Started {
        pid: u32,
    },
    Stdout {
        #[serde(with = "b64")]
        data: Vec<u8>,
    },
    Stderr {
        #[serde(with = "b64")]
        data: Vec<u8>,
    },
    Exit {
        code: i32,
    },
    Done,
    /// Acknowledges an armed watch, a connected port_forward or an attached lsp_request.
    Ready,
    Error {
        kind: ErrorKind,
        message: String,
    },
    Info {
        version: Cow<'static, str>,
        uptime_secs: u64,
        procs: usize,
        sessions: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        os: Option<Cow<'static, str>>,
    },
    Procs {
        procs: Vec<ProcInfo>,
    },
    Data {
        #[serde(with = "b64")]
        data: Vec<u8>,
    },
    Entries {
        entries: Vec<DirEntry>,
    },
    Stat {
        info: FileInfo,
    },
    SessionCreated {
        id: String,
    },
    LspStarted {
        server_id: String,
    },
    Sessions {
        sessions: Vec<String>,
    },
    Match {
        file: Arc<str>,
        line: u64,
        content: String,
    },
    Replaced {
        file: String,
        replacements: u64,
    },
    Event {
        kind: EventKind,
        path: String,
    },
    GitStatusResult {
        branch: String,
        ahead: u32,
        behind: u32,
        files: Vec<GitFileStatus>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        truncated: bool,
    },
    GitCommitResult {
        hash: String,
    },
    GitBranches {
        current: String,
        branches: Vec<String>,
    },
}

impl Response {
    pub fn error(kind: ErrorKind, message: impl Into<String>) -> Self {
        Response::Error {
            kind,
            message: message.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    Created,
    Modified,
    Deleted,
    Renamed,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GitBranchOp {
    List,
    Create,
    Delete,
    Checkout,
}

/// One porcelain-v2 file entry; `staged`/`unstaged` are the XY status codes.
#[derive(Debug, Deserialize, Serialize)]
pub struct GitFileStatus {
    pub path: String,
    pub staged: char,
    pub unstaged: char,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    BadRequest,
    NotFound,
    Unimplemented,
    Internal,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    File,
    Dir,
    Symlink,
    Other,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct DirEntry {
    pub name: String,
    pub kind: FileKind,
    pub size: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct FileInfo {
    pub kind: FileKind,
    pub size: u64,
    pub mode: u32,
    pub mtime_epoch_secs: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ProcInfo {
    pub pid: u32,
    pub argv: Vec<String>,
    pub detached: bool,
    pub state: Cow<'static, str>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    pub started_at_epoch_secs: u64,
}

/// Why a `data`/`data_end` upload stream ended without a clean `data_end`.
pub enum FeedError {
    Io(io::Error, &'static str),
    Bad(&'static str),
}

/// Reads one frame into `line` (cleared first, reused across calls), capped at MAX_FRAME; false on clean EOF.
pub async fn read_frame_into<R: AsyncBufRead + Unpin>(
    r: &mut R,
    line: &mut Vec<u8>,
) -> io::Result<bool> {
    line.clear();
    loop {
        let available = r.fill_buf().await?;
        if available.is_empty() {
            return Ok(!line.is_empty());
        }
        if let Some(pos) = memchr::memchr(b'\n', available) {
            line.extend_from_slice(&available[..pos]);
            r.consume(pos + 1);
            cap_check(line.len())?;
            return Ok(true);
        }
        let n = available.len();
        line.extend_from_slice(available);
        r.consume(n);
        cap_check(line.len())?;
    }
}

pub async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, resp: &Response) -> io::Result<()> {
    let mut buf = Vec::new();
    render_frame(&mut buf, resp)?;
    w.write_all(&buf).await?;
    w.flush().await
}

/// Writes `frames` as one buffered batch, so a burst costs one write syscall; `buf` is reused.
pub async fn write_frames<W: AsyncWrite + Unpin>(
    w: &mut W,
    buf: &mut Vec<u8>,
    frames: &[Response],
) -> io::Result<()> {
    buf.clear();
    for frame in frames {
        if let Err(e) = render_frame(buf, frame) {
            // the frames rendered before the oversized one still reach the client
            w.write_all(buf).await?;
            w.flush().await?;
            return Err(e);
        }
        if buf.len() > MAX_FRAME {
            w.write_all(buf).await?;
            buf.clear();
        }
    }
    w.write_all(buf).await?;
    w.flush().await
}

/// Hand-renders `{"type":KIND,"data":"<base64>"}` into `buf`; base64 needs no JSON escaping.
pub async fn write_chunk_frame<W: AsyncWrite + Unpin>(
    w: &mut W,
    buf: &mut Vec<u8>,
    kind: &str,
    data: &[u8],
) -> io::Result<()> {
    let b64_len = base64::encoded_len(data.len(), true)
        .ok_or_else(|| io::Error::other("chunk too large to encode"))?;
    let total = CHUNK_FRAME_PRE.len()
        + kind.len()
        + CHUNK_FRAME_MID.len()
        + b64_len
        + CHUNK_FRAME_END.len();
    // grow-only: buf[..total] is fully overwritten, so the zero-fill runs once at high-water.
    if buf.len() < total {
        buf.resize(total, 0);
    }
    let mut at = 0;
    for part in [CHUNK_FRAME_PRE, kind.as_bytes(), CHUNK_FRAME_MID] {
        buf[at..at + part.len()].copy_from_slice(part);
        at += part.len();
    }
    STANDARD
        .encode_slice(data, &mut buf[at..at + b64_len])
        .map_err(io::Error::other)?;
    at += b64_len;
    buf[at..at + CHUNK_FRAME_END.len()].copy_from_slice(CHUNK_FRAME_END);
    w.write_all(&buf[..total]).await?;
    w.flush().await
}

/// Maps an io error to an Error frame, classifying NotFound apart from a real failure.
pub async fn err_frame<W: AsyncWrite + Unpin>(
    w: &mut W,
    e: &io::Error,
    op: &str,
) -> io::Result<()> {
    let kind = if e.kind() == io::ErrorKind::NotFound {
        ErrorKind::NotFound
    } else {
        ErrorKind::Internal
    };
    write_frame(w, &Response::error(kind, format!("{op}: {e}"))).await
}

/// Writes a finished subprocess verb's terminal frame: Done, else `label: stderr` as Internal.
pub async fn subprocess_result<W: AsyncWrite + Unpin>(
    w: &mut W,
    success: bool,
    label: &str,
    stderr: &[u8],
) -> io::Result<()> {
    if success {
        return write_frame(w, &Response::Done).await;
    }
    let msg = String::from_utf8_lossy(stderr);
    error_frame(w, ErrorKind::Internal, format!("{label}: {}", msg.trim())).await
}

/// Writes the terminal Error frame of a failed verb.
pub async fn error_frame<W: AsyncWrite + Unpin>(
    w: &mut W,
    kind: ErrorKind,
    message: impl Into<String>,
) -> io::Result<()> {
    write_frame(w, &Response::error(kind, message)).await
}

/// Streams `reader` back as `data` frames until EOF; a source read error returns as the inner error so the caller can reap.
pub async fn stream_data_frames<R, W>(
    reader: &mut R,
    w: &mut W,
    buf: &mut [u8],
    frame: &mut Vec<u8>,
) -> io::Result<Result<(), io::Error>>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    loop {
        match reader.read(buf).await {
            Ok(0) => return Ok(Ok(())),
            Ok(n) => write_chunk_frame(w, frame, "data", &buf[..n]).await?,
            Err(e) => return Ok(Err(e)),
        }
    }
}

/// Feeds client `data` frames into `sink` until `data_end`; the caller flushes and closes `sink`.
pub async fn feed_data_frames<R, S>(reader: &mut R, sink: &mut S) -> Result<(), FeedError>
where
    R: AsyncBufRead + Unpin,
    S: AsyncWrite + Unpin,
{
    let mut frame = Vec::new();
    let mut decoded = Vec::new();
    loop {
        if !read_frame_into(reader, &mut frame)
            .await
            .map_err(|e| FeedError::Io(e, "read"))?
        {
            return Err(FeedError::Bad("stream ended before data_end"));
        }
        match parse_request(&frame, &mut decoded) {
            Ok(Request::Data { data }) => {
                sink.write_all(&data)
                    .await
                    .map_err(|e| FeedError::Io(e, "write"))?;
                decoded = data;
            }
            Ok(Request::DataEnd) => return Ok(()),
            _ => return Err(FeedError::Bad("expected data or data_end")),
        }
    }
}

/// Writes the terminal error frame for a failed `feed_data_frames`.
pub async fn write_feed_error<W: AsyncWrite + Unpin>(w: &mut W, err: FeedError) -> io::Result<()> {
    match err {
        FeedError::Io(e, op) => err_frame(w, &e, op).await,
        FeedError::Bad(message) => error_frame(w, ErrorKind::BadRequest, message).await,
    }
}

pub(crate) fn parse_request(frame: &[u8], buf: &mut Vec<u8>) -> serde_json::Result<Request> {
    if let Some(data) = decode_bulk_frame(frame, DATA_FRAME_HEAD, buf) {
        return Ok(Request::Data { data });
    }
    if let Some(data) = decode_bulk_frame(frame, STDIN_FRAME_HEAD, buf) {
        return Ok(Request::Stdin { data });
    }
    serde_json::from_slice(frame)
}

fn decode_bulk_frame(frame: &[u8], head: &[u8], out: &mut Vec<u8>) -> Option<Vec<u8>> {
    let b64 = frame.strip_prefix(head)?.strip_suffix(b"\"}")?;
    out.resize(base64::decoded_len_estimate(b64.len()), 0);
    let n = STANDARD.decode_slice(b64, out).ok()?;
    out.truncate(n);
    Some(std::mem::take(out))
}

fn cap_check(len: usize) -> io::Result<()> {
    if len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "frame exceeds cap",
        ));
    }
    Ok(())
}

/// Renders one newline-terminated frame onto `buf`, capped because every client rejects a larger one.
fn render_frame(buf: &mut Vec<u8>, resp: &Response) -> io::Result<()> {
    let start = buf.len();
    serde_json::to_writer(&mut *buf, resp).map_err(io::Error::other)?;
    if let Err(e) = cap_check(buf.len() - start + 1) {
        buf.truncate(start);
        return Err(e);
    }
    buf.push(b'\n');
    Ok(())
}

mod b64 {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(data: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(&base64::display::Base64Display::new(data, &STANDARD))
    }

    /// Decodes inside the visitor so a bulk `data` frame never allocates an intermediate String.
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        struct B64Visitor;
        impl serde::de::Visitor<'_> for B64Visitor {
            type Value = Vec<u8>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a base64 string")
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Vec<u8>, E> {
                STANDARD.decode(v).map_err(E::custom)
            }
        }
        d.deserialize_str(B64Visitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURES_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../protocol/wire/fixtures/v1");
    const PROTO_VERSION: u32 = 1;

    #[test]
    fn request_roundtrip_and_unknown_fields_ignored() {
        let raw = br#"{"v":1,"op":"exec","argv":["echo","hi"],"cwd":"/tmp","future_field":true}"#;
        let req: Request = serde_json::from_slice(raw).expect("parse");
        match req {
            Request::Exec(e) => {
                assert_eq!(e.argv, ["echo", "hi"]);
                assert_eq!(e.cwd.as_deref(), Some("/tmp"));
                assert!(!e.detach);
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn data_fields_are_base64() {
        let frame = serde_json::to_string(&Response::Stdout {
            data: b"hi".to_vec(),
        })
        .expect("encode");
        assert_eq!(frame, r#"{"type":"stdout","data":"aGk="}"#);
    }

    #[tokio::test]
    async fn chunk_frame_parses_back_to_serde_response() {
        let payloads: Vec<Vec<u8>> = vec![
            Vec::new(),
            b"a".to_vec(),
            b"ab".to_vec(),
            b"abc".to_vec(),
            (0u8..=255).collect(),
        ];
        let mut frame = Vec::new();
        for kind in ["data", "stdout", "stderr"] {
            for payload in &payloads {
                let mut rendered = Vec::new();
                write_chunk_frame(&mut rendered, &mut frame, kind, payload)
                    .await
                    .expect("render");
                assert_eq!(rendered.pop(), Some(b'\n'), "{kind}: newline-terminated");
                let got = match serde_json::from_slice::<Response>(&rendered) {
                    Ok(Response::Data { data }) if kind == "data" => data,
                    Ok(Response::Stdout { data }) if kind == "stdout" => data,
                    Ok(Response::Stderr { data }) if kind == "stderr" => data,
                    other => panic!("{kind}: parsed to {other:?}"),
                };
                assert_eq!(&got, payload, "{kind}: payload roundtrip");
            }
        }
    }

    #[tokio::test]
    async fn chunk_frame_matches_resp_data_fixture() {
        let raw = std::fs::read(format!("{FIXTURES_DIR}/resp_data.json")).expect("fixture");
        let Response::Data { data } =
            serde_json::from_slice::<Response>(&raw).expect("parse fixture")
        else {
            panic!("resp_data.json is not a data frame");
        };
        let mut rendered = Vec::new();
        let mut frame = Vec::new();
        write_chunk_frame(&mut rendered, &mut frame, "data", &data)
            .await
            .expect("render");
        let got: serde_json::Value = serde_json::from_slice(&rendered).expect("parse rendered");
        let want: serde_json::Value = serde_json::from_slice(&raw).expect("parse fixture json");
        assert_eq!(got, want);
    }

    #[tokio::test]
    async fn write_frames_keeps_the_frames_before_an_oversized_one() {
        let mut sink = Vec::new();
        let mut buf = Vec::new();
        let frames = [
            Response::Match {
                file: "a.txt".into(),
                line: 1,
                content: "short".into(),
            },
            Response::Match {
                file: "b.txt".into(),
                line: 1,
                content: "\u{1}".repeat(MAX_FRAME / 4),
            },
        ];
        let err = write_frames(&mut sink, &mut buf, &frames)
            .await
            .expect_err("oversized frame must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        let sent = String::from_utf8(sink).expect("utf8");
        assert_eq!(
            sent.lines().count(),
            1,
            "exactly the short frame reached the sink"
        );
        assert!(sent.contains("a.txt"), "{sent}");
    }

    #[test]
    fn render_frame_counts_the_newline_against_the_cap() {
        let frame = |content: String| Response::Match {
            file: "a".into(),
            line: 1,
            content,
        };
        let overhead = serde_json::to_vec(&frame(String::new()))
            .expect("encode")
            .len();
        let mut buf = Vec::new();
        render_frame(&mut buf, &frame("a".repeat(MAX_FRAME - overhead)))
            .expect_err("a body of MAX_FRAME bytes plus its newline exceeds the cap");
        render_frame(&mut buf, &frame("a".repeat(MAX_FRAME - overhead - 1)))
            .expect("a body one byte shorter fits");
        assert_eq!(buf.len(), MAX_FRAME);
    }

    #[tokio::test]
    async fn frame_reader_caps_oversized_lines() {
        let big = vec![b'a'; MAX_FRAME + 2];
        let mut r = tokio::io::BufReader::new(big.as_slice());
        let err = read_frame_into(&mut r, &mut Vec::new())
            .await
            .expect_err("must reject");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn enum_value_sets_match_fixture() {
        fn rendered<T: serde::Serialize>(variants: &[T]) -> Vec<String> {
            variants
                .iter()
                .map(|v| {
                    serde_json::to_value(v)
                        .expect("encode variant")
                        .as_str()
                        .expect("string enum")
                        .to_string()
                })
                .collect()
        }
        let raw = std::fs::read(format!("{FIXTURES_DIR}/enums.json")).expect("enums fixture");
        let fixture: std::collections::BTreeMap<String, Vec<String>> =
            serde_json::from_slice(&raw).expect("parse enums fixture");
        let want = std::collections::BTreeMap::from([
            (
                "error_kind".to_string(),
                rendered(&[
                    ErrorKind::BadRequest,
                    ErrorKind::NotFound,
                    ErrorKind::Unimplemented,
                    ErrorKind::Internal,
                ]),
            ),
            (
                "event_kind".to_string(),
                rendered(&[
                    EventKind::Created,
                    EventKind::Modified,
                    EventKind::Deleted,
                    EventKind::Renamed,
                ]),
            ),
            (
                "file_kind".to_string(),
                rendered(&[
                    FileKind::File,
                    FileKind::Dir,
                    FileKind::Symlink,
                    FileKind::Other,
                ]),
            ),
            (
                "git_branch_action".to_string(),
                rendered(&[
                    GitBranchOp::List,
                    GitBranchOp::Create,
                    GitBranchOp::Delete,
                    GitBranchOp::Checkout,
                ]),
            ),
        ]);
        assert_eq!(fixture, want);
    }

    #[test]
    fn golden_fixtures_parse() {
        let dir = FIXTURES_DIR;
        let mut seen = 0;
        for entry in std::fs::read_dir(dir).expect("fixtures dir") {
            let path = entry.expect("entry").path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let Some(stem) = name.strip_suffix(".json") else {
                continue;
            };
            if name.starts_with('.') {
                continue;
            }
            let raw = std::fs::read(&path).expect("read fixture");
            if stem.starts_with("req_") {
                serde_json::from_slice::<Request>(&raw).unwrap_or_else(|e| panic!("{name}: {e}"));
            } else if stem.starts_with("resp_") {
                let resp: Response =
                    serde_json::from_slice(&raw).unwrap_or_else(|e| panic!("{name}: {e}"));
                let back = serde_json::to_value(&resp).expect("encode response");
                let want: serde_json::Value = serde_json::from_slice(&raw).expect("fixture json");
                assert_eq!(back, want, "{name}: round-trip drift");
            } else {
                continue;
            }
            seen += 1;
        }
        assert_eq!(
            seen, 65,
            "fixture corpus: adding a verb means adding its fixture"
        );
    }

    #[test]
    fn info_os_is_optional_on_the_wire() {
        let read = |name: &str| -> Option<String> {
            let raw = std::fs::read(format!("{FIXTURES_DIR}/{name}")).expect("fixture");
            match serde_json::from_slice::<Response>(&raw).expect("parse") {
                Response::Info { os, .. } => os.map(Cow::into_owned),
                other => panic!("wrong variant: {other:?}"),
            }
        };
        assert_eq!(read("resp_info.json").as_deref(), Some("linux"));
        assert_eq!(read("resp_info_legacy.json"), None);
    }

    #[test]
    fn resume_carries_the_snapshot_clock_in_milliseconds() {
        let raw = std::fs::read(format!("{FIXTURES_DIR}/req_resume.json")).expect("fixture");
        match serde_json::from_slice::<Request>(&raw).expect("parse") {
            Request::Resume { unix_ms } => assert_eq!(unix_ms, 1_735_689_600_000),
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn bulk_frame_heads_carry_the_proto_version() {
        let head = format!("{{\"v\":{PROTO_VERSION},");
        for frame_head in [DATA_FRAME_HEAD, STDIN_FRAME_HEAD] {
            assert!(frame_head.starts_with(head.as_bytes()));
        }
    }

    #[test]
    fn bulk_frame_heads_match_the_fixture_shape() {
        for (head, fixture) in [
            (DATA_FRAME_HEAD, "req_data.json"),
            (STDIN_FRAME_HEAD, "req_stdin.json"),
        ] {
            let raw = std::fs::read(format!("{FIXTURES_DIR}/{fixture}")).expect("read fixture");
            assert!(raw.starts_with(head), "{fixture}");
        }
    }

    #[test]
    fn fast_and_serde_stdin_frames_decode_the_same_bytes() {
        let payloads: [&[u8]; 4] = [b"", b"a", b"\xff\xff\xfe", &[0x5a; 1000]];
        let mut buf = Vec::new();
        for payload in payloads {
            let b64 = STANDARD.encode(payload);
            for line in [
                format!("{{\"v\":1,\"op\":\"stdin\",\"data\":\"{b64}\"}}"),
                format!(
                    "{{\"v\":1,\"op\":\"stdin\",\"data\":\"{}\"}}",
                    b64.replace('/', "\\/")
                ),
                format!("{{\"op\":\"stdin\",\"data\":\"{b64}\",\"future\":1}}"),
            ] {
                match parse_request(line.as_bytes(), &mut buf) {
                    Ok(Request::Stdin { data }) => assert_eq!(data, payload, "{line}"),
                    other => panic!("{line}: {other:?}"),
                }
            }
        }
    }

    #[tokio::test]
    async fn fast_and_serde_data_frames_feed_the_same_bytes() {
        let payloads: [&[u8]; 4] = [b"", b"a", b"\xff\xff\xfe", &[0x5a; 1000]];
        let mut input = Vec::new();
        let mut want = Vec::new();
        for payload in payloads {
            let b64 = STANDARD.encode(payload);
            for line in [
                format!("{{\"v\":1,\"op\":\"data\",\"data\":\"{b64}\"}}\n"),
                format!(
                    "{{\"v\":1,\"op\":\"data\",\"data\":\"{}\"}}\n",
                    b64.replace('/', "\\/")
                ),
                format!("{{\"op\":\"data\",\"data\":\"{b64}\",\"future\":1}}\n"),
            ] {
                input.extend_from_slice(line.as_bytes());
                want.extend_from_slice(payload);
            }
        }
        input.extend_from_slice(b"{\"v\":1,\"op\":\"data_end\"}\n");
        let mut reader = tokio::io::BufReader::new(input.as_slice());
        let mut sink = Vec::new();
        assert!(feed_data_frames(&mut reader, &mut sink).await.is_ok());
        assert_eq!(sink, want);
    }

    #[tokio::test]
    async fn a_failed_upload_renders_a_bad_request_frame() {
        let cases: [(&[u8], &str); 3] = [
            (b"{\"v\":1,\"op\":\"ps\"}\n", "expected data or data_end"),
            (
                b"{\"v\":1,\"op\":\"data\",\"data\":\"!!!\"}\n",
                "expected data or data_end",
            ),
            (b"", "stream ended before data_end"),
        ];
        for (input, message) in cases {
            let mut reader = tokio::io::BufReader::new(input);
            let mut sink = Vec::new();
            let err = feed_data_frames(&mut reader, &mut sink)
                .await
                .expect_err("the upload must fail");
            let mut out = Vec::new();
            write_feed_error(&mut out, err).await.expect("write");
            assert_eq!(
                String::from_utf8(out).expect("utf8"),
                format!(
                    "{{\"type\":\"error\",\"kind\":\"bad_request\",\"message\":\"{message}\"}}\n"
                )
            );
        }
    }
}
