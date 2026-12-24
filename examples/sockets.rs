//! `cargo run --example sockets -- <namespace> <rooms,…|->`: how many sockets are in any of the rooms.
use socketio_redis_emitter::Emitter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [namespace, rooms] = args.as_slice() else {
        return Err("usage: sockets <namespace> <rooms|->".into());
    };
    let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());
    let client = redis::Client::open(url)?;
    let io = Emitter::new(client.get_multiplexed_async_connection().await?).of(namespace);
    let rooms = rooms.split(',').filter(|room| *room != "-");
    let message = rooms.fold(io.broadcast(), |message, room| message.to(room));
    println!("{}", message.sockets(&client).await?.len());
    Ok(())
}
