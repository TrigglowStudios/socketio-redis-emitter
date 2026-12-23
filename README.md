# socketio-redis-emitter

Emit to [Socket.IO](https://socket.io) clients from Rust, through the Redis channels of
[`@socket.io/redis-adapter`](https://github.com/socketio/socket.io-redis-adapter). The Node.js servers keep the
connections and need no change; this crate is the Rust counterpart of
[`@socket.io/redis-emitter`](https://github.com/socketio/socket.io-redis-emitter).

```rust
let redis = redis::Client::open("redis://127.0.0.1")?.get_multiplexed_async_connection().await?;
let io = socketio_redis_emitter::Emitter::new(redis);

io.to("room1").emit("hello", &serde_json::json!({ "from": "rust" })).await?;
io.of("/admin").except("room2").emit("refresh", &()).await?;
```

It works with any async connection of the [`redis`](https://crates.io/crates/redis) crate, `ConnectionManager` included.

## Limits

- Only the classic adapter (`createAdapter`), not the sharded or Redis Streams ones.
- It emits. It doesn't join, leave or disconnect sockets, and it can't ask for an acknowledgement.
- Redis pub/sub keeps nothing: a message published while a server is disconnected from Redis is lost for its clients.

## Tests

`interop/` runs the crate against two real Socket.IO servers that share a Redis:

```bash
cargo build --examples
cd interop && npm install && npm test
```

Set `REDIS_URL` if Redis isn't on `redis://127.0.0.1:6379`.

## License

MIT
