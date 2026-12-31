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

//! NRI multiplexes two unary ttRPC streams over one Unix socket.
//! See containerd/nri pkg/net/multiplex and containerd/ttrpc channel.go.

use std::io::{Error, ErrorKind, Result};

use prost::Message;
use prost::bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

const RUNTIME_SERVICE: &str = "nri.pkg.api.v1alpha1.Runtime";
const METHOD_REGISTER_PLUGIN: &str = "RegisterPlugin";
const PLUGIN_NAME: &str = "kaptain-cpu";
const PLUGIN_INDEX: &str = "50";

const PLUGIN: u32 = 1;
const RUNTIME: u32 = 2;
const HEADER: usize = 10;
const MAX_MESSAGE: usize = 4 << 20;

#[derive(Message)]
pub(super) struct Register {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub index: String,
}

#[derive(Message)]
pub(super) struct Request {
    #[prost(string, tag = "1")]
    pub service: String,
    #[prost(string, tag = "2")]
    pub method: String,
    #[prost(bytes = "bytes", tag = "3")]
    pub payload: Bytes,
}

#[derive(Message)]
pub(super) struct Response {
    #[prost(message, optional, tag = "1")]
    pub status: Option<Status>,
    #[prost(bytes, tag = "2")]
    pub payload: Vec<u8>,
}

#[derive(Message)]
pub(super) struct Status {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(string, tag = "2")]
    pub message: String,
}

pub(super) struct Connection {
    socket: UnixStream,
    plugin: BytesMut,
    runtime: BytesMut,
}

pub(super) enum Incoming {
    Registered,
    Call(u32, Request),
}

impl Connection {
    pub async fn register(socket: UnixStream) -> Result<Self> {
        let mut conn = Self {
            socket,
            plugin: BytesMut::new(),
            runtime: BytesMut::new(),
        };
        let request = Request {
            service: RUNTIME_SERVICE.into(),
            method: METHOD_REGISTER_PLUGIN.into(),
            payload: Register {
                name: PLUGIN_NAME.into(),
                index: PLUGIN_INDEX.into(),
            }
            .encode_to_vec()
            .into(),
        };
        conn.send(RUNTIME, 1, 1, request).await?;
        Ok(conn)
    }

    async fn send(&mut self, channel: u32, id: u32, kind: u8, msg: impl Message) -> Result<()> {
        let len = msg.encoded_len();
        let mut frame = Vec::with_capacity(8 + HEADER + len);
        frame.extend(channel.to_be_bytes());
        frame.extend(((HEADER + len) as u32).to_be_bytes());
        frame.extend((len as u32).to_be_bytes());
        frame.extend(id.to_be_bytes());
        frame.extend([kind, 0]);
        msg.encode(&mut frame)?;
        self.socket.write_all(&frame).await
    }

    pub async fn reply(
        &mut self,
        id: u32,
        result: std::result::Result<Vec<u8>, &'static str>,
    ) -> Result<()> {
        let response = match result {
            Ok(payload) => Response {
                status: None,
                payload,
            },
            Err(message) => Response {
                status: Some(Status {
                    code: 3,
                    message: message.into(),
                }),
                payload: Vec::new(),
            },
        };
        self.send(PLUGIN, id, 2, response).await
    }

    // A mux write can split a ttRPC message anywhere, including inside its header.
    // Configure can arrive before the RegisterPlugin response on the other stream.
    pub async fn next(&mut self) -> Result<Incoming> {
        loop {
            if let Some((id, payload)) = message(&mut self.plugin, 1)? {
                return Ok(Incoming::Call(id, Request::decode(payload.freeze())?));
            }
            if let Some((id, payload)) = message(&mut self.runtime, 2)? {
                let response = Response::decode(payload)?;
                if id != 1 || response.status.is_some_and(|s| s.code != 0) {
                    return Err(Error::other("NRI registration rejected"));
                }
                return Ok(Incoming::Registered);
            }
            let buffer = match self.socket.read_u32().await? {
                PLUGIN => &mut self.plugin,
                RUNTIME => &mut self.runtime,
                _ => return Err(ErrorKind::InvalidData.into()),
            };
            let n = self.socket.read_u32().await? as usize;
            if n == 0 || n > MAX_MESSAGE + HEADER {
                return Err(ErrorKind::InvalidData.into());
            }
            let start = buffer.len();
            buffer.resize(start + n, 0);
            self.socket.read_exact(&mut buffer[start..]).await?;
        }
    }
}

fn message(buffer: &mut BytesMut, kind: u8) -> Result<Option<(u32, BytesMut)>> {
    if buffer.len() < HEADER {
        return Ok(None);
    }
    let mut header = &buffer[..HEADER];
    let len = header.get_u32() as usize;
    let id = header.get_u32();
    if len > MAX_MESSAGE || header.get_u8() != kind || header.get_u8() != 0 {
        return Err(ErrorKind::InvalidData.into());
    }
    if buffer.len() < HEADER + len {
        return Ok(None);
    }
    buffer.advance(HEADER);
    Ok(Some((id, buffer.split_to(len))))
}
