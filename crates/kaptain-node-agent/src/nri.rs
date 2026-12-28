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

//! Container creation and update events on a containerd NRI v0.11 session.

mod transport;

#[cfg(test)]
mod tests;

use std::io;
use std::time::Duration;

use prost::Message;
use tokio::net::UnixStream;
use tokio::time::timeout;

use self::transport::{Connection, Incoming};

const HANDSHAKE: Duration = Duration::from_secs(10);
const PLUGIN_SERVICE: &str = "nri.pkg.api.v1alpha1.Plugin";
const METHOD_CONFIGURE: &str = "Configure";
const METHOD_SYNCHRONIZE: &str = "Synchronize";
const METHOD_CREATE_CONTAINER: &str = "CreateContainer";
const METHOD_UPDATE_CONTAINER: &str = "UpdateContainer";
const METHOD_SHUTDOWN: &str = "Shutdown";

// NRI sets bit (event number - 1) for CREATE_CONTAINER (4) and UPDATE_CONTAINER (8).
const EVENTS: i32 = (1 << 3) | (1 << 7);

/// The two NRI requests handled by the node agent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContainerEvent {
    Create,
    Update,
}

/// Register on a connected socket and pass each container request to the handler.
/// Return an empty payload to leave the pending request unchanged.
///
/// # Errors
/// Returns an error on connection loss, invalid framing or a failed handshake.
pub async fn serve(
    socket: UnixStream,
    handle: impl Fn(ContainerEvent, &[u8]) -> Result<Vec<u8>, &'static str>,
) -> io::Result<()> {
    let mut conn = subscribe(socket).await?;
    loop {
        let Incoming::Call(id, request) = conn.next().await? else {
            return Err(io::Error::other("duplicate NRI registration response"));
        };
        if request.service != PLUGIN_SERVICE {
            conn.reply(id, Err("unknown NRI service")).await?;
            continue;
        }
        let payload = request.payload.as_ref();
        let result = match request.method.as_str() {
            METHOD_CREATE_CONTAINER => handle(ContainerEvent::Create, payload),
            METHOD_UPDATE_CONTAINER => handle(ContainerEvent::Update, payload),
            // Acknowledge each snapshot chunk without replaying container events.
            METHOD_SYNCHRONIZE => SynchronizeRequest::decode(payload)
                .map(|sync| SynchronizeResponse { more: sync.more }.encode_to_vec())
                .map_err(|_| "invalid NRI sync"),
            METHOD_SHUTDOWN => return conn.reply(id, Ok(Vec::new())).await,
            _ => Err("unexpected NRI method"),
        };
        conn.reply(id, result).await?;
    }
}

async fn subscribe(socket: UnixStream) -> io::Result<Connection> {
    timeout(HANDSHAKE, handshake(socket)).await?
}

async fn handshake(socket: UnixStream) -> io::Result<Connection> {
    let mut conn = Connection::register(socket).await?;
    let mut registered = false;
    let mut configured = false;
    while !registered || !configured {
        match conn.next().await? {
            Incoming::Registered if !registered => registered = true,
            Incoming::Call(id, req)
                if !configured
                    && req.service == PLUGIN_SERVICE
                    && req.method == METHOD_CONFIGURE =>
            {
                conn.reply(id, Ok(ConfigureResponse { events: EVENTS }.encode_to_vec()))
                    .await?;
                configured = true;
            }
            _ => return Err(io::Error::other("unexpected NRI handshake message")),
        }
    }
    Ok(conn)
}

// Session fields from containerd/nri v0.11 pkg/api/api.proto.
#[derive(Message)]
struct ConfigureResponse {
    #[prost(int32, tag = "2")]
    events: i32,
}

#[derive(Message)]
struct SynchronizeRequest {
    #[prost(bool, tag = "3")]
    more: bool,
}

#[derive(Message)]
struct SynchronizeResponse {
    #[prost(bool, tag = "2")]
    more: bool,
}
