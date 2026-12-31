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

//! Stateless HTTPS endpoint for Node status admission.

mod cpu_normalization;

use std::error::Error;
use std::time::Duration;

use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use k8s_openapi::ByteString;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};

const TIMEOUT: Duration = Duration::from_secs(10);
// A review can contain both the old and new Node.
const MAX_REVIEW_BYTES: usize = 8 * 1024 * 1024;

pub(crate) async fn serve() -> Result<(), Box<dyn Error>> {
    let chain = CertificateDer::pem_file_iter("/etc/kaptain/tls/tls.crt")?
        .collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_file("/etc/kaptain/tls/tls.key")?;
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(chain, key)?;
    let acceptor = TlsAcceptor::from(std::sync::Arc::new(config));
    let listener = TcpListener::bind("0.0.0.0:9443").await?;
    tracing::info!(addr = %listener.local_addr()?, "Serving Node status webhook");
    loop {
        let (socket, _) = listener.accept().await?;
        let acceptor = acceptor.clone();
        tokio::spawn(async move {
            let Ok(Ok(tls)) = timeout(TIMEOUT, acceptor.accept(socket)).await else {
                return;
            };
            if let Err(error) = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(TIMEOUT)
                .serve_connection(TokioIo::new(tls), service_fn(handle))
                .await
            {
                tracing::debug!(%error, "Admission connection closed");
            }
        });
    }
}

async fn handle(req: Request<Incoming>) -> http::Result<Response<Full<Bytes>>> {
    let error = |status| Response::builder().status(status).body(Full::default());
    if req.uri().path() != "/mutate-node-status" || req.method() != Method::POST {
        return error(StatusCode::NOT_FOUND);
    }
    let body = Limited::new(req.into_body(), MAX_REVIEW_BYTES);
    let bytes = match timeout(TIMEOUT, body.collect()).await {
        Ok(Ok(body)) => body.to_bytes(),
        Ok(Err(_)) => return error(StatusCode::PAYLOAD_TOO_LARGE),
        Err(_) => return error(StatusCode::REQUEST_TIMEOUT),
    };
    let Ok(review) = serde_json::from_slice(&bytes) else {
        return error(StatusCode::BAD_REQUEST);
    };
    // AdmissionReview encodes patch bytes as a base64 string.
    let mut response = cpu_normalization::admit(review);
    let patch = response.patch.take();
    let mut review = json!(response.into_review());
    if let Some(bytes) = patch {
        review["response"]["patch"] = json!(ByteString(bytes));
    }
    Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(review.to_string().into()))
}
