# socketio-redis-emitter

[![CI](https://github.com/TrigglowStudios/socketio-redis-emitter/actions/workflows/ci.yml/badge.svg)](https://github.com/TrigglowStudios/socketio-redis-emitter/actions/workflows/ci.yml)

Emit to [Socket.IO](https://socket.io) clients from Rust, through the Redis channels of
[`@socket.io/redis-adapter`](https://github.com/socketio/socket.io-redis-adapter). The Node.js servers keep the
connections and need no change; this crate is the Rust counterpart of
[`@socket.io/redis-emitter`](https://github.com/socketio/socket.io-redis-emitter).

## Install

```bash
cargo add socketio-redis-emitter --git https://github.com/TrigglowStudios/socketio-redis-emitter
cargo add redis
```

## Use

```rust
let redis = redis::Client::open("redis://127.0.0.1")?.get_multiplexed_async_connection().await?;
let io = socketio_redis_emitter::Emitter::new(redis);

io.to("room1").emit("hello", &serde_json::json!({ "from": "rust" })).await?;
io.of("/admin").except("room2").emit("refresh", &()).await?;
```

The payload is anything that implements `serde::Serialize`. If the adapter was created with a `key`, set the same one with
`Emitter::new(redis).key("my-key")`.

It works with any async connection of the [`redis`](https://crates.io/crates/redis) crate, `ConnectionManager` included.

It runs on Tokio by default; for smol, use `default-features = false, features = ["smol"]`. Needs Rust 1.88 or later.

### Who is connected

`sockets` asks every server for the ids of the sockets in some rooms. It opens a Redis connection for the answers and waits
for all of them, so give it a time limit:

```rust
let client = redis::Client::open("redis://127.0.0.1")?;
let online = tokio::time::timeout(Duration::from_secs(1), io.to("room1").sockets(&client)).await??;
println!("{} clients in room1", online.len());
```

`fetch_sockets` is `fetchSockets()`: also their rooms and what the servers keep in `socket.data`, leaving out the rooms in
`except`:

```rust
for socket in io.to("room1").except("staff").fetch_sockets(&client).await? {
    println!("{} is in {:?}: {}", socket.id, socket.rooms, socket.data);
}
```

### Disconnect

```rust
io.to("room1").disconnect(true).await?;
```

`true` closes the whole connection; `false`, only this namespace.

## Limits

- Only the classic adapter (`createAdapter`), not the sharded or Redis Streams ones.
- It doesn't make sockets join or leave rooms, and it can't ask for an acknowledgement.
- Redis pub/sub keeps nothing: a message published while a server is disconnected from Redis is lost for its clients.

## Tests

`interop/` runs the crate against two real Socket.IO servers that share a Redis:

```bash
cargo build --examples
cd interop && npm install && npm test
```

Set `REDIS_URL` if Redis isn't on `redis://127.0.0.1:6379`.

## Contributing

Issues and pull requests are welcome. Run `cargo fmt`, `cargo clippy --all-targets -- -D warnings` and the tests above first.

## License

[MIT](LICENSE)
