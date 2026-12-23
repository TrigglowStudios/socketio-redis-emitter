//! `cargo run --example emit -- <namespace> <rooms,…|-> <except,…|-> <event> '<json>'`
use socketio_redis_emitter::Emitter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [namespace, rooms, except, event, payload] = args.as_slice() else {
        return Err("usage: emit <namespace> <rooms|-> <except|-> <event> <json>".into());
    };
    let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());
    let connection = redis::Client::open(url)?
        .get_multiplexed_async_connection()
        .await?;
    let io = Emitter::new(connection).of(namespace);
    let list = |s: &str| {
        s.split(',')
            .filter(|r| *r != "-")
            .map(String::from)
            .collect::<Vec<_>>()
    };
    let mut message = io.broadcast();
    for room in list(rooms) {
        message = message.to(room);
    }
    for room in list(except) {
        message = message.except(room);
    }
    message
        .emit(event, &serde_json::from_str::<serde_json::Value>(payload)?)
        .await?;
    Ok(())
}
