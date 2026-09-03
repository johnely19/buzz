//! `issues list --limit N` must return the first N issues of the queue's
//! no-limit result, in the same order.
//!
//! Regression test for the relay-side limit defect: the relay applies `limit`
//! to the community-wide kind-1621 recency window in SQL (`buzz-db`:
//! `ORDER BY created_at DESC, id ASC LIMIT $n`, no `#a` predicate) and
//! re-applies the `#a` repo filter in memory only AFTER that cap
//! (`buzz-relay` bridge: `filters_match`), so a relay-side `limit` returns a
//! sliding recent-time subset of the repo — its size tracks *other* repos'
//! filing traffic — instead of the repo's first N issues.
//!
//! The fix keeps `--limit` off the wire and caps client-side. These tests
//! drive the built `buzz` binary (`env!("CARGO_BIN_EXE_buzz")`) against a
//! mock `/query` relay that faithfully emulates the relay as deployed
//! (defective limit semantics), so the contract is proven at the CLI seam.
//!
//! Fixture — 124 kind-1621 events in one community, distinct `created_at`,
//! community order `created_at DESC, id ASC`:
//! ranks 1-57 other repos' events (62 product-queue + 14 platform-queue
//! across the two bands), ranks 58-105 the demo repo's 48 (newest first),
//! ranks 106-124 the remaining others. Demo's newest is the community's
//! 58th-newest — the ratio measured live on the production relay on
//! 2026-09-03 (57 community-wide events newer than demo's newest). At a
//! relay-side `limit 50` the window (ranks 1-50) therefore holds zero demo
//! events: `got 0 / expected 48`.

use std::net::SocketAddr;
use std::process::Command;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::State;
use axum::http::Response;
use axum::routing::post;
use axum::Router;
use serde_json::{json, Value};
use tokio::net::TcpListener;

/// Test-only identity for `BUZZ_PRIVATE_KEY` — it signs the NIP-98 header,
/// which the mock ignores. Not a credential.
const TEST_PRIVATE_KEY: &str = "0101010101010101010101010101010101010101010101010101010101010101";

/// Repo owner pubkey for every fixture event (64-char hex, CLI-validated).
const REPO_OWNER: &str = "1212121212121212121212121212121212121212121212121212121212121212";

const DEMO_REPO: &str = "demo-queue";
const DEMO_COUNT: usize = 48;
/// Community-wide rank of the demo repo's newest event.
const DEMO_NEWEST_RANK: usize = 58;
const COMMUNITY_SIZE: usize = 124;

fn a_value(repo_id: &str) -> String {
    format!("30617:{REPO_OWNER}:{repo_id}")
}

/// Deterministic 64-hex id per community rank — sortable, unique, readable
/// in failure output.
fn id_for_rank(rank: usize) -> String {
    format!("{rank:064x}")
}

/// How the 76 non-demo events split across the other repos (62 product, 14
/// platform), in two recency bands around the demo block.
fn other_repo_for(rank: usize) -> &'static str {
    match rank {
        1..=45 => "product-queue",
        46..=57 => "platform-queue",
        106..=122 => "product-queue",
        _ => "platform-queue",
    }
}

/// One kind-1621 issue event at community rank `rank` (rank 1 = newest).
fn event_for_rank(rank: usize, repo_id: &str) -> Value {
    json!({
        "id": id_for_rank(rank),
        "pubkey": REPO_OWNER,
        "created_at": 1_788_400_000i64 - rank as i64,
        "kind": 1621,
        "tags": [["a", a_value(repo_id)]],
        "content": format!("issue rank {rank} in {repo_id}"),
        "sig": format!("{rank:0128x}"),
    })
}

/// The community-wide candidate set in the relay's deterministic order
/// (`created_at DESC, id ASC`) — what the relay's SQL sees, across all repos.
fn community() -> Vec<Value> {
    let mut events = Vec::with_capacity(COMMUNITY_SIZE);
    let demo_block = DEMO_NEWEST_RANK..DEMO_NEWEST_RANK + DEMO_COUNT;
    for rank in 1..=COMMUNITY_SIZE {
        let repo = if demo_block.contains(&rank) {
            DEMO_REPO
        } else {
            other_repo_for(rank)
        };
        events.push(event_for_rank(rank, repo));
    }
    events
}

/// The demo repo's 48 ids in no-limit order (community order restricted to
/// demo) — the expected result of every `--limit N` call, pre-truncation.
fn demo_ids_in_order() -> Vec<String> {
    (DEMO_NEWEST_RANK..DEMO_NEWEST_RANK + DEMO_COUNT)
        .map(id_for_rank)
        .collect()
}

fn event_matches_a(event: &Value, a_values: &[String]) -> bool {
    let Some(want) = a_values.first() else {
        return false;
    };
    let want = want.as_str();
    event["tags"].as_array().is_some_and(|tags| {
        tags.iter().any(|tag| {
            tag.as_array().is_some_and(|t| {
                t.len() == 2
                    && t.first().and_then(Value::as_str) == Some("a")
                    && t.get(1).and_then(Value::as_str) == Some(want)
            })
        })
    })
}

/// Mock relay state: the candidate set, every recorded request body, and the
/// AC4 variant flag that skips the `#a` post-filter.
#[derive(Clone)]
struct MockState {
    events: Arc<Vec<Value>>,
    recorded: Arc<Mutex<Vec<Value>>>,
    skip_a_post_filter: bool,
}

/// `POST /query` — faithful emulation of the relay as deployed:
/// `limit` caps the community-wide recency window FIRST (the SQL LIMIT,
/// applied before any `#a` scoping), then the `#a` repo filter is re-applied
/// in memory on what survived the cap (the bridge's post-cap `filters_match`).
/// With no `limit` the relay returns every `#a`-matching row (its silent
/// 1,000-row `DEFAULT_MAX_PAGE_LIMIT` ceiling sits far above the fixture).
async fn query_handler(State(state): State<MockState>, body: String) -> Response<Body> {
    let filters: Vec<Value> =
        serde_json::from_str(&body).expect("request body is a JSON array of filters");
    state
        .recorded
        .lock()
        .expect("recorded lock")
        .push(Value::Array(filters.clone()));
    let filter = filters.first().cloned().expect("at least one filter");

    let limit = filter.get("limit").and_then(Value::as_u64);
    let a_values: Vec<String> = filter
        .get("#a")
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();

    let window: Vec<Value> = match limit {
        Some(n) => state.events.iter().take(n as usize).cloned().collect(),
        None => state.events.iter().cloned().collect(),
    };
    let matched: Vec<Value> = if state.skip_a_post_filter {
        window
    } else {
        window
            .into_iter()
            .filter(|event| event_matches_a(event, &a_values))
            .collect()
    };

    let payload = serde_json::to_string(&Value::Array(matched)).expect("serialize response");
    Response::builder()
        .status(200)
        .header("content-type", "application/json")
        .body(Body::from(payload))
        .expect("build response")
}

/// Spawn the mock relay on a random local port; returns its base URL and the
/// shared record of every request body it received.
///
/// Every test here runs on the multi-thread runtime flavor: the binary-driven
/// tests block synchronously in `Command::output()` while the `buzz`
/// subprocess talks to the mock, so the server task needs a worker thread a
/// current-thread runtime would never schedule.
async fn spawn_mock(skip_a_post_filter: bool) -> (String, Arc<Mutex<Vec<Value>>>) {
    let state = MockState {
        events: Arc::new(community()),
        recorded: Arc::new(Mutex::new(Vec::new())),
        skip_a_post_filter,
    };
    let recorded = Arc::clone(&state.recorded);
    let app = Router::new()
        .route("/query", post(query_handler))
        .with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock relay");
    let addr: SocketAddr = listener.local_addr().expect("mock relay addr");
    tokio::spawn(async move { axum::serve(listener, app).await.expect("serve mock relay") });
    (format!("http://{addr}"), recorded)
}

/// Run `buzz issues list` against the mock and return the printed event ids
/// in output order. Drives the built binary, not an in-process symbol, so
/// the red at the unfixed base is the true CLI behavior.
fn run_issues_list(relay_url: &str, limit: Option<u32>) -> Vec<String> {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_buzz"));
    cmd.env("BUZZ_RELAY_URL", relay_url)
        .env("BUZZ_PRIVATE_KEY", TEST_PRIVATE_KEY)
        .env_remove("BUZZ_AUTH_TAG")
        .args([
            "issues",
            "list",
            "--repo-owner",
            REPO_OWNER,
            "--repo-id",
            DEMO_REPO,
        ]);
    if let Some(n) = limit {
        cmd.arg("--limit").arg(n.to_string());
    }
    let out = cmd.output().expect("spawn buzz binary");
    assert!(
        out.status.success(),
        "buzz exited with {}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    let events: Vec<Value> =
        serde_json::from_slice(&out.stdout).expect("stdout is a JSON array of events");
    events
        .iter()
        .map(|event| event["id"].as_str().expect("event id").to_string())
        .collect()
}

/// Baseline: no `--limit` → all 48 demo issues in community order. This
/// holds at the defective base too (no `limit` key means the SQL window
/// never caps below the repo), which is what makes the red tests
/// unambiguous: same mock, same repo filter, only the limit differs.
#[tokio::test(flavor = "multi_thread")]
async fn no_limit_returns_all_48_demo_issues() {
    let (url, _recorded) = spawn_mock(false).await;
    let ids = run_issues_list(&url, None);
    assert_eq!(ids.len(), DEMO_COUNT, "got {} / expected 48", ids.len());
    assert_eq!(ids, demo_ids_in_order());
}

/// AC1 — the accepted base red. At N=50 the 50-event community window
/// (ranks 1-50, all other repos) holds zero demo events, while the no-limit
/// result is all 48: `got 0 / expected 48` at the execution base. Green once
/// the cap is applied client-side.
#[tokio::test(flavor = "multi_thread")]
async fn limit_50_returns_all_48_demo_issues() {
    let (url, _recorded) = spawn_mock(false).await;
    let ids = run_issues_list(&url, Some(50));
    assert_eq!(ids.len(), DEMO_COUNT, "got {} / expected 48", ids.len());
    assert_eq!(ids, demo_ids_in_order());
}

/// AC2 — invariance: `--limit N` ≡ no-limit[..N], element-for-element by id,
/// same order, for N ∈ {1, 5, 47, 48, 50, 100}; N ≥ 48 → the whole 48.
#[tokio::test(flavor = "multi_thread")]
async fn limit_n_is_first_n_of_no_limit() {
    let (url, _recorded) = spawn_mock(false).await;
    let all = demo_ids_in_order();
    for n in [1u32, 5, 47, 48, 50, 100] {
        let ids = run_issues_list(&url, Some(n));
        let want: Vec<String> = all.iter().take(n as usize).cloned().collect();
        assert_eq!(
            ids,
            want,
            "N={n}: got {} / expected {}",
            ids.len(),
            want.len()
        );
    }
}

/// AC3 — outgoing-filter contract: across every list call (no-limit and each
/// N), no filter the CLI sends may carry a `limit` key. The relay's
/// pre-scope cap IS the defect; re-introducing a wire-side limit re-opens
/// the sliding-window bug.
#[tokio::test(flavor = "multi_thread")]
async fn outgoing_filters_carry_no_limit_key() {
    let (url, recorded) = spawn_mock(false).await;
    run_issues_list(&url, None);
    for n in [1u32, 5, 47, 48, 50, 100] {
        run_issues_list(&url, Some(n));
    }
    let bodies = recorded.lock().expect("recorded lock");
    assert!(!bodies.is_empty(), "mock must have recorded request bodies");
    for body in bodies.iter() {
        for filter in body.as_array().expect("recorded body is a filter array") {
            assert!(
                filter.get("limit").is_none(),
                "outgoing filter carries limit: {filter}"
            );
        }
    }
}

/// AC4 — wrong-reason control. A mock variant that skips the `#a`
/// post-filter answers the same filter with the raw 50-event community
/// window: 50 events, zero demo overlap. The AC1/AC2 assertions compare id
/// membership and order, never bare counts, so a fixture that happened to
/// satisfy the count could not pass them. Driven with a handcrafted filter —
/// deterministic before and after the fix, because it binds the harness and
/// the assertion, not the binary.
#[tokio::test(flavor = "multi_thread")]
async fn raw_window_without_a_post_filter_shares_no_demo_ids() {
    let (url, _recorded) = spawn_mock(true).await;
    let body = json!([{ "kinds": [1621], "#a": [a_value(DEMO_REPO)], "limit": 50 }]);
    let response = reqwest::Client::new()
        .post(format!("{url}/query"))
        .json(&body)
        .send()
        .await
        .expect("POST /query");
    assert!(response.status().is_success());
    let events: Vec<Value> = response.json().await.expect("response is a JSON array");
    assert_eq!(events.len(), 50, "raw window is the full 50-event cap");
    let demo = demo_ids_in_order();
    let overlap: Vec<&str> = events
        .iter()
        .filter_map(|event| event["id"].as_str())
        .filter(|id| demo.iter().any(|demo_id| demo_id == id))
        .collect();
    assert!(
        overlap.is_empty(),
        "raw window must share zero ids with the demo repo, shared: {overlap:?}"
    );
}
