// Copyright 2026 The Kaptain Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use k8s_openapi::jiff::Timestamp;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use super::*;

const TOKEN_PATH: &str = "/latest/api/token";
const TOKEN_HEADER: &str = "x-aws-ec2-metadata-token";
const TOKEN_TTL_HEADER: &str = "x-aws-ec2-metadata-token-ttl-seconds";

struct MockImds {
    token_requests: AtomicUsize,
    action_requests: AtomicUsize,
    active_token: Mutex<String>,
    action_responses: Mutex<Vec<(StatusCode, String)>>,
}

impl MockImds {
    fn new(responses: Vec<(StatusCode, &str)>) -> Arc<Self> {
        Arc::new(Self {
            token_requests: AtomicUsize::new(0),
            action_requests: AtomicUsize::new(0),
            active_token: Mutex::new(String::new()),
            action_responses: Mutex::new(
                responses
                    .into_iter()
                    .map(|(status, body)| (status, body.to_owned()))
                    .collect(),
            ),
        })
    }

    async fn start(self: &Arc<Self>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = self.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let state = state.clone();
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(stream),
                            service_fn(move |req| handle(state.clone(), req)),
                        )
                        .await;
                });
            }
        });
        format!("http://{addr}")
    }
}

async fn handle(
    state: Arc<MockImds>,
    req: Request<Incoming>,
) -> http::Result<Response<Full<Bytes>>> {
    let response = |status: StatusCode, body: String| {
        Response::builder()
            .status(status)
            .body(Full::new(Bytes::from(body)))
    };
    match (req.method(), req.uri().path()) {
        (&Method::PUT, TOKEN_PATH) => {
            let ttl = req
                .headers()
                .get(TOKEN_TTL_HEADER)
                .expect("IMDSv2 token TTL header")
                .clone();
            let n = state.token_requests.fetch_add(1, Ordering::SeqCst) + 1;
            let token = format!("tok-{n}");
            *state.active_token.lock().await = token.clone();
            Response::builder()
                .status(StatusCode::OK)
                .header(TOKEN_TTL_HEADER, ttl)
                .body(Full::new(Bytes::from(token)))
        }
        (&Method::GET, SPOT_ACTION_PATH) => {
            state.action_requests.fetch_add(1, Ordering::SeqCst);
            let sent = req
                .headers()
                .get(TOKEN_HEADER)
                .and_then(|v| v.to_str().ok());
            let active = state.active_token.lock().await.clone();
            if sent != Some(active.as_str()) {
                return response(StatusCode::UNAUTHORIZED, String::new());
            }
            let mut queue = state.action_responses.lock().await;
            if queue.is_empty() {
                response(StatusCode::NOT_FOUND, String::new())
            } else {
                let (status, body) = queue.remove(0);
                response(status, body)
            }
        }
        _ => response(StatusCode::NOT_FOUND, String::new()),
    }
}

fn test_provider(endpoint: &str) -> AWSProvider {
    let builder = Client::builder()
        .endpoint(endpoint)
        .unwrap()
        .max_attempts(1);
    AWSProvider {
        client: builder.clone().build(),
        builder,
        poll_interval: Duration::from_millis(10),
    }
}

#[tokio::test]
async fn caches_token_across_404_polls_and_parses_spot_action() {
    let mock = MockImds::new(vec![
        (StatusCode::NOT_FOUND, ""),
        (
            StatusCode::OK,
            r#"{"action":"terminate","time":"2026-12-27T14:02:00Z"}"#,
        ),
    ]);
    let endpoint = mock.start().await;
    let mut provider = test_provider(&endpoint);

    assert_eq!(provider.poll_once().await.unwrap(), None);
    let notice = provider.poll_once().await.unwrap().unwrap();
    let expected_time: Timestamp = "2026-12-27T14:02:00Z".parse().unwrap();
    assert_eq!(
        notice,
        InterruptionNotice {
            kind: InterruptionKind::Terminate,
            time: Some(Time(expected_time)),
        }
    );
    assert_eq!(mock.token_requests.load(Ordering::SeqCst), 1);
    assert_eq!(mock.action_requests.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn refreshes_token_after_unauthorized_response() {
    let mock = MockImds::new(vec![
        (StatusCode::NOT_FOUND, ""),
        (
            StatusCode::OK,
            r#"{"action":"terminate","time":"2026-12-27T14:05:00Z"}"#,
        ),
    ]);
    let endpoint = mock.start().await;
    let mut provider = test_provider(&endpoint);

    assert_eq!(provider.poll_once().await.unwrap(), None);
    // Simulate an IMDS restart or early token revocation.
    *mock.active_token.lock().await = "revoked".to_owned();

    let notice = tokio::time::timeout(Duration::from_secs(5), provider.next_notice())
        .await
        .expect("interruption notice after token refresh");
    assert_eq!(notice.kind, InterruptionKind::Terminate);
    assert_eq!(mock.token_requests.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn next_notice_retries_transient_errors_until_interruption_arrives() {
    let mock = MockImds::new(vec![
        (StatusCode::INTERNAL_SERVER_ERROR, "imds busy"),
        (StatusCode::NOT_FOUND, ""),
        (
            StatusCode::OK,
            r#"{"action":"terminate","time":"2026-12-27T14:10:00Z"}"#,
        ),
    ]);
    let endpoint = mock.start().await;
    let mut provider = test_provider(&endpoint);

    let notice = tokio::time::timeout(Duration::from_secs(5), provider.next_notice())
        .await
        .expect("interruption notice before timeout");
    assert_eq!(notice.kind, InterruptionKind::Terminate);
    assert_eq!(mock.action_requests.load(Ordering::SeqCst), 3);
}
