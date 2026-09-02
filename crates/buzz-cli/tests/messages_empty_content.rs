use std::net::SocketAddr;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::{to_bytes, Body};
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use axum::routing::{any, post, put};
use axum::Router;
use nostr::Event;
use tempfile::NamedTempFile;
use tokio::net::TcpListener;

const CHANNEL: &str = "11111111-1111-4111-8111-111111111111";
const PRIVATE_KEY: &str = "0101010101010101010101010101010101010101010101010101010101010101";

#[derive(Clone)]
struct RecordingState {
    events: Arc<AtomicU32>,
    uploads: Arc<AtomicU32>,
    other: Arc<AtomicU32>,
    contents: Arc<Mutex<Vec<Vec<u8>>>>,
    descriptor_url: Arc<Mutex<String>>,
}

struct RecordingRelay {
    base_url: String,
    state: RecordingState,
}

impl RecordingRelay {
    async fn start() -> Self {
        let state = RecordingState {
            events: Arc::new(AtomicU32::new(0)),
            uploads: Arc::new(AtomicU32::new(0)),
            other: Arc::new(AtomicU32::new(0)),
            contents: Arc::new(Mutex::new(Vec::new())),
            descriptor_url: Arc::new(Mutex::new(String::new())),
        };
        let app = Router::new()
            .route("/events", post(record_event))
            .route("/upload", put(record_upload))
            .fallback(any(record_other))
            .with_state(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address: SocketAddr = listener.local_addr().unwrap();
        let base_url = format!("http://{address}");
        *state.descriptor_url.lock().unwrap() = format!("{base_url}/blob/test.png");
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { base_url, state }
    }

    fn assert_counts(&self, events: u32, uploads: u32, other: u32) {
        assert_eq!(
            self.state.events.load(Ordering::SeqCst),
            events,
            "event requests"
        );
        assert_eq!(
            self.state.uploads.load(Ordering::SeqCst),
            uploads,
            "upload requests"
        );
        assert_eq!(
            self.state.other.load(Ordering::SeqCst),
            other,
            "other requests"
        );
    }

    fn only_content(&self) -> Vec<u8> {
        let contents = self.state.contents.lock().unwrap();
        assert_eq!(contents.len(), 1, "one signed event must be recorded");
        contents[0].clone()
    }
}

async fn record_event(
    State(state): State<RecordingState>,
    request: Request<Body>,
) -> Response<Body> {
    state.events.fetch_add(1, Ordering::SeqCst);
    let body = to_bytes(request.into_body(), usize::MAX).await.unwrap();
    let event = serde_json::from_slice::<Event>(&body).unwrap();
    state
        .contents
        .lock()
        .unwrap()
        .push(event.content.into_bytes());
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(Body::from(
            r#"{"event_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","accepted":true,"message":""}"#,
        ))
        .unwrap()
}

async fn record_upload(State(state): State<RecordingState>) -> Response<Body> {
    state.uploads.fetch_add(1, Ordering::SeqCst);
    let url = state.descriptor_url.lock().unwrap().clone();
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(Body::from(format!(
            r#"{{"url":"{url}","sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","size":68,"type":"image/png","uploaded":1788000000}}"#
        )))
        .unwrap()
}

async fn record_other(
    State(state): State<RecordingState>,
    request: Request<Body>,
) -> Response<Body> {
    state.other.fetch_add(1, Ordering::SeqCst);
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .body(Body::from(format!(
            "unexpected {} {}",
            request.method(),
            request.uri()
        )))
        .unwrap()
}

fn run(base_url: &str, args: &[&str], stdin: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_buzz"));
    child
        .env_clear()
        .env("BUZZ_RELAY_URL", base_url)
        .env("BUZZ_PRIVATE_KEY", PRIVATE_KEY)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = child.spawn().unwrap();
    use std::io::Write;
    child.stdin.take().unwrap().write_all(stdin).unwrap();
    child.wait_with_output().unwrap()
}

fn send_args(content: &str) -> [&str; 6] {
    [
        "messages",
        "send",
        "--channel",
        CHANNEL,
        "--content",
        content,
    ]
}

fn expect_empty_publication() -> bool {
    std::env::var("EXPECT_EMPTY_PUBLICATION").as_deref() == Ok("1")
}

#[tokio::test]
async fn p1_empty_stdin_exits_before_any_request() {
    let relay = RecordingRelay::start().await;
    let base_url = relay.base_url.clone();
    let output = tokio::task::spawn_blocking(move || run(&base_url, &send_args("-"), b""))
        .await
        .unwrap();
    if expect_empty_publication() {
        assert!(output.status.success());
        assert!(String::from_utf8_lossy(&output.stdout).contains("event_id"));
        relay.assert_counts(1, 0, 0);
        assert_eq!(relay.only_content(), b"");
        return;
    }
    assert_eq!(output.status.code(), Some(1));
    assert!(!String::from_utf8_lossy(&output.stdout).contains("event_id"));
    relay.assert_counts(0, 0, 0);
}

#[tokio::test]
async fn p2_literal_empty_exits_before_any_request() {
    let relay = RecordingRelay::start().await;
    let base_url = relay.base_url.clone();
    let output = tokio::task::spawn_blocking(move || run(&base_url, &send_args(""), b""))
        .await
        .unwrap();
    if expect_empty_publication() {
        assert!(output.status.success());
        assert!(String::from_utf8_lossy(&output.stdout).contains("event_id"));
        relay.assert_counts(1, 0, 0);
        assert_eq!(relay.only_content(), b"");
        return;
    }
    assert_eq!(output.status.code(), Some(1));
    assert!(!String::from_utf8_lossy(&output.stdout).contains("event_id"));
    relay.assert_counts(0, 0, 0);
}

#[tokio::test]
async fn p3_non_empty_stdin_is_signed_byte_exactly() {
    let relay = RecordingRelay::start().await;
    let stdin = b"trailing newline stays\n";
    let base_url = relay.base_url.clone();
    let output = tokio::task::spawn_blocking(move || run(&base_url, &send_args("-"), stdin))
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    relay.assert_counts(1, 0, 0);
    assert_eq!(relay.only_content(), stdin);
}

#[tokio::test]
async fn p4_attachment_only_uploads_and_signs_media_markdown() {
    let relay = RecordingRelay::start().await;
    let mut fixture = NamedTempFile::with_suffix(".png").unwrap();
    use std::io::Write;
    fixture
        .write_all(b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\0\x01\0\0\0\x01\x08\x06\0\0\0\x1f\x15\xc4\x89\0\0\0\x0dIDAT\x08\xd7c\xf8\xff\xff?\0\x05\xfe\x02\xfe\xa7\xde\xb7\x00\0\0\0\0IEND\xaeB`\x82")
        .unwrap();
    let path = fixture.path().to_str().unwrap().to_owned();
    let base_url = relay.base_url.clone();
    let output = tokio::task::spawn_blocking(move || {
        let args = [
            "messages",
            "send",
            "--channel",
            CHANNEL,
            "--content",
            "",
            "--file",
            &path,
        ];
        run(&base_url, &args, b"")
    })
    .await
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    relay.assert_counts(1, 1, 0);
    assert_eq!(
        relay.only_content(),
        format!("\n![image]({}/blob/test.png)", relay.base_url).into_bytes()
    );
}
