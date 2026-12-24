//! Emit to [Socket.IO](https://socket.io) clients from Rust, through the Redis channels of `@socket.io/redis-adapter`.
//!
//! The Node.js servers keep the connections; this publishes the same messages they send each other, so no change is
//! needed on their side. It works with the classic adapter (`createAdapter`), not the sharded or streams ones.
//!
//! ```no_run
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let redis = redis::Client::open("redis://127.0.0.1")?.get_multiplexed_async_connection().await?;
//! let io = socketio_redis_emitter::Emitter::new(redis);
//! io.to("room1").emit("hello", &serde_json::json!({ "from": "rust" })).await?;
//! io.of("/admin").except("room2").emit("refresh", &()).await?;
//! # Ok(()) }
//! ```
//!
//! Redis pub/sub keeps nothing: a message published while a server is disconnected from Redis is lost for its clients.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

use futures_util::StreamExt;
use redis::aio::ConnectionLike;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};

/// Socket.IO's EVENT packet type.
const EVENT: u8 = 2;
/// A server ignores messages with its own id (six random characters), never this one.
const UID: &str = "emitter";
/// The request that asks each server for the sockets it has in some rooms.
const SOCKETS: u8 = 0;
/// The request that disconnects them.
const DISCONNECT: u8 = 4;
/// The request that asks each server for all it knows of some sockets.
const FETCH: u8 = 5;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Request<'a> {
    uid: &'a str,
    request_id: &'a str,
    r#type: u8,
    rooms: &'a [String],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Fetch<'a> {
    uid: &'a str,
    request_id: &'a str,
    r#type: u8,
    opts: Options<'a>,
}

#[derive(Serialize)]
struct Disconnect<'a> {
    uid: &'a str,
    r#type: u8,
    opts: Options<'a>,
    close: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Response<T> {
    request_id: String,
    #[serde(default = "none")]
    sockets: Option<Vec<T>>,
}

fn none<T>() -> Option<Vec<T>> {
    None
}

/// A client of some server, as that server knows it.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[non_exhaustive]
pub struct RemoteSocket {
    /// `socket.id`.
    pub id: String,
    /// `socket.rooms`: the one with its own id is among them.
    #[serde(default)]
    pub rooms: Vec<String>,
    /// `socket.data`, what the server keeps about it.
    #[serde(default)]
    pub data: serde_json::Value,
    /// `socket.handshake`: headers, query, address, `auth`... It may carry the credentials the client connected with.
    #[serde(default)]
    pub handshake: serde_json::Value,
}

#[derive(Serialize)]
struct Packet<'a, T: ?Sized> {
    r#type: u8,
    data: (&'a str, &'a T),
    nsp: &'a str,
}

#[derive(Serialize)]
struct Options<'a> {
    rooms: &'a [String],
    except: &'a [String],
    flags: Flags,
}

#[derive(Clone, Copy, Default, Serialize)]
struct Flags {
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    volatile: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    compress: Option<bool>,
}

/// Why a message wasn't sent.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Redis refused the message or can't be reached.
    Redis(redis::RedisError),
    /// The payload can't be written as MessagePack.
    Payload(rmp_serde::encode::Error),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Redis(e) => write!(f, "redis: {e}"),
            Error::Payload(e) => write!(f, "payload: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Redis(e) => Some(e),
            Error::Payload(e) => Some(e),
        }
    }
}

/// Emits to one namespace. Cheap to clone if the connection is.
#[derive(Clone)]
pub struct Emitter<C> {
    connection: C,
    key: String,
    namespace: String,
}

impl<C: ConnectionLike + Clone> Emitter<C> {
    /// The main namespace (`/`), with the adapter's default key (`socket.io`).
    pub fn new(connection: C) -> Self {
        Emitter {
            connection,
            key: "socket.io".into(),
            namespace: "/".into(),
        }
    }

    /// The `key` option the servers' adapter was created with.
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = key.into();
        self
    }

    /// The same emitter for another namespace.
    pub fn of(&self, namespace: &str) -> Self {
        let namespace = if namespace.starts_with('/') {
            namespace.to_string()
        } else {
            format!("/{namespace}")
        };
        Emitter {
            connection: self.connection.clone(),
            key: self.key.clone(),
            namespace,
        }
    }

    /// Starts a message for the clients in a room.
    pub fn to(&self, room: impl Into<String>) -> Broadcast<'_, C> {
        self.broadcast().to(room)
    }

    /// Starts a message for every client that isn't in a room.
    pub fn except(&self, room: impl Into<String>) -> Broadcast<'_, C> {
        self.broadcast().except(room)
    }

    /// To every client of the namespace.
    pub async fn emit<T: Serialize + ?Sized>(&self, event: &str, payload: &T) -> Result<(), Error> {
        self.broadcast().emit(event, payload).await
    }

    /// Starts a message with no rooms yet: as it is, for every client of the namespace.
    pub fn broadcast(&self) -> Broadcast<'_, C> {
        Broadcast {
            emitter: self,
            rooms: Vec::new(),
            except: Vec::new(),
            flags: Flags::default(),
        }
    }
}

/// One message being addressed.
#[must_use = "nothing is sent until `emit`, `disconnect`, `sockets` or `fetch_sockets`"]
pub struct Broadcast<'a, C> {
    emitter: &'a Emitter<C>,
    rooms: Vec<String>,
    except: Vec<String>,
    flags: Flags,
}

impl<C: ConnectionLike + Clone> Broadcast<'_, C> {
    /// Adds a room: clients in any of them get the message, once.
    pub fn to(mut self, room: impl Into<String>) -> Self {
        let room = room.into();
        if !self.rooms.contains(&room) {
            self.rooms.push(room);
        }
        self
    }

    /// Leaves out the clients in a room.
    pub fn except(mut self, room: impl Into<String>) -> Self {
        self.except.push(room.into());
        self
    }

    /// May be dropped for a client that isn't ready to receive it.
    pub fn volatile(mut self) -> Self {
        self.flags.volatile = true;
        self
    }

    /// Whether the servers compress the message (they do by default, if compression is on).
    pub fn compress(mut self, compress: bool) -> Self {
        self.flags.compress = Some(compress);
        self
    }

    /// Sends the message.
    pub async fn emit<T: Serialize + ?Sized>(self, event: &str, payload: &T) -> Result<(), Error> {
        let message = self.message(event, payload)?;
        let mut connection = self.emitter.connection.clone();
        redis::cmd("PUBLISH")
            .arg(self.channel())
            .arg(message)
            .query_async::<()>(&mut connection)
            .await
            .map_err(Error::Redis)
    }

    /// Disconnects the clients from the namespace, on every server. With `close`, their whole connection: they don't
    /// reconnect by themselves either way. What was emitted to them before arrives first.
    ///
    /// Nobody confirms it: a server that is disconnected from Redis keeps its clients.
    pub async fn disconnect(self, close: bool) -> Result<(), Error> {
        let request = Disconnect {
            uid: UID,
            r#type: DISCONNECT,
            opts: self.options(),
            close,
        };
        let mut connection = self.emitter.connection.clone();
        redis::cmd("PUBLISH")
            .arg(self.requests())
            .arg(json(&request)?)
            .query_async::<()>(&mut connection)
            .await
            .map_err(Error::Redis)
    }

    /// The ids of the sockets that are in any of the rooms (or in the namespace, with no rooms), on every server. Nothing
    /// is sent to them, and `except` isn't taken into account.
    ///
    /// Answers come through pub/sub, which needs a connection of its own: `client` opens it, for this call only.
    ///
    /// It waits until every server has answered, so give it a time limit: one that has just died counts as a server
    /// until Redis notices.
    pub async fn sockets(self, client: &redis::Client) -> Result<HashSet<String>, Error> {
        let id = request_id();
        let request = Request {
            uid: UID,
            request_id: &id,
            r#type: SOCKETS,
            rooms: &self.rooms,
        };
        let sockets = self.ask(client, &id, &request).await?;
        Ok(sockets.into_iter().collect())
    }

    /// The same as `fetchSockets()` in Node.js: the sockets this message would reach, on every server, with their rooms
    /// and their `socket.data`.
    ///
    /// It asks and waits as [`sockets`](Self::sockets) does, so give it a time limit too.
    pub async fn fetch_sockets(self, client: &redis::Client) -> Result<Vec<RemoteSocket>, Error> {
        let id = request_id();
        let request = Fetch {
            uid: UID,
            request_id: &id,
            r#type: FETCH,
            opts: self.options(),
        };
        self.ask(client, &id, &request).await
    }

    /// Asks every server and puts together the sockets they answer with.
    async fn ask<T: DeserializeOwned>(
        &self,
        client: &redis::Client,
        id: &str,
        request: &impl Serialize,
    ) -> Result<Vec<T>, Error> {
        let Emitter { key, namespace, .. } = self.emitter;
        let responses = format!("{key}-response#{namespace}#");
        let request = json(request)?;

        let mut answers = client.get_async_pubsub().await.map_err(Error::Redis)?;
        // Servers with `publishOnSpecificResponseChannel` answer in the second one.
        let own = format!("{responses}{UID}#");
        let channels = [responses, own];
        answers.subscribe(&channels).await.map_err(Error::Redis)?;

        let mut connection = self.emitter.connection.clone();
        let mut servers: usize = redis::cmd("PUBLISH")
            .arg(self.requests())
            .arg(request)
            .query_async(&mut connection)
            .await
            .map_err(Error::Redis)?;
        let mut sockets = Vec::new();
        let mut answers = answers.on_message();
        while servers > 0 {
            let Some(message) = answers.next().await else {
                let gone = std::io::Error::from(std::io::ErrorKind::ConnectionAborted);
                return Err(Error::Redis(gone.into()));
            };
            // Answers to the servers' own requests come here too, some of them in MessagePack.
            let answer = serde_json::from_slice::<Response<T>>(message.get_payload_bytes());
            if let Some(answer) = answer.ok().filter(|a| a.request_id == id) {
                servers -= 1;
                sockets.extend(answer.sockets.into_iter().flatten());
            }
        }
        Ok(sockets)
    }

    /// Where the servers listen for what they have to do.
    fn requests(&self) -> String {
        format!("{}-request#{}#", self.emitter.key, self.emitter.namespace)
    }

    fn options(&self) -> Options<'_> {
        Options {
            rooms: &self.rooms,
            except: &self.except,
            flags: self.flags,
        }
    }

    /// A single room gets its own channel, so servers with nobody in it skip the message without decoding it.
    fn channel(&self) -> String {
        let base = format!("{}#{}#", self.emitter.key, self.emitter.namespace);
        match self.rooms.as_slice() {
            [room] => format!("{base}{room}#"),
            _ => base,
        }
    }

    fn message<T: Serialize + ?Sized>(&self, event: &str, payload: &T) -> Result<Vec<u8>, Error> {
        let packet = Packet {
            r#type: EVENT,
            data: (event, payload),
            nsp: &self.emitter.namespace,
        };
        // Field names, not positions: the servers read these as JavaScript objects.
        rmp_serde::to_vec_named(&(UID, packet, self.options())).map_err(Error::Payload)
    }
}

fn json(request: &impl Serialize) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(request).map_err(|e| Error::Redis(std::io::Error::from(e).into()))
}

/// Different for every request of every process.
fn request_id() -> String {
    static SENT: AtomicU64 = AtomicU64::new(0);
    let sent = SENT.fetch_add(1, Ordering::Relaxed);
    let random = RandomState::new().hash_one(sent);
    format!("{UID}-{random:016x}-{sent}")
}
