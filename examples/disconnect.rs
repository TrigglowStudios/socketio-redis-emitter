//! `cargo run --example disconnect -- <namespace> <rooms,…|-> <except,…|-> <close>`
use socketio_redis_emitter::Emitter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [namespace, rooms, except, close] = args.as_slice() else {
        return Err("usage: disconnect <namespace> <rooms|-> <except|-> <true|false>".into());
    };
    let url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());
    let client = redis::Client::open(url)?;
    let io = Emitter::new(client.get_multiplexed_async_connection().await?).of(namespace);
    let list = |names: &str| -> Vec<String> {
        let names = names.split(',').filter(|room| *room != "-");
        names.map(String::from).collect()
    };
    let message = list(rooms).into_iter().fold(io.broadcast(), |m, r| m.to(r));
    let message = list(except).into_iter().fold(message, |m, r| m.except(r));
    message.disconnect(close.parse()?).await?;
    Ok(())
}
