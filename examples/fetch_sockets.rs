//! `cargo run --example fetch_sockets -- <namespace> <rooms,…|-> <except,…|->`: the sockets, one per line, as JSON.
use socketio_redis_emitter::Emitter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [namespace, rooms, except] = args.as_slice() else {
        return Err("usage: fetch_sockets <namespace> <rooms|-> <except|->".into());
    };
    let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());
    let client = redis::Client::open(url)?;
    let io = Emitter::new(client.get_multiplexed_async_connection().await?).of(namespace);
    let list = |names: &str| -> Vec<String> {
        let names = names.split(',').filter(|name| *name != "-");
        names.map(String::from).collect()
    };
    let message = list(rooms)
        .into_iter()
        .fold(io.broadcast(), |message, room| message.to(room));
    let message = list(except)
        .into_iter()
        .fold(message, |message, room| message.except(room));
    for socket in message.fetch_sockets(&client).await? {
        let (id, rooms, data) = (socket.id, socket.rooms, socket.data);
        println!(
            "{}",
            serde_json::json!({ "id": id, "rooms": rooms, "data": data })
        );
    }
    Ok(())
}
