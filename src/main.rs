use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    signal,
    sync::broadcast,
};
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() {
    let subscriber = tracing_subscriber::FmtSubscriber::new();
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let listener = TcpListener::bind("localhost:8080").await.unwrap();
    let (tx, _rx) = broadcast::channel(10);
    let token = CancellationToken::new();
    let cancel_token = token.clone();
    tokio::spawn(async move {
        tracing::info!("Listening for shutdown signal");
        match signal::ctrl_c().await {
            Ok(()) => {
                tracing::warn!("Shutting Tasks");
                cancel_token.cancel();
            }
            Err(err) => {
                tracing::error!("Unable to listen for shutdown signal: {}", err);
            }
        }
    });
    loop {
        let token = token.clone();
        let (mut socket, address) = listener.accept().await.unwrap();
        let tx = tx.clone();
        let mut rx = tx.subscribe();
        tokio::spawn(async move {
            let (stream_reader, mut stream_writer) = socket.split();
            let mut message = String::new();
            let mut reader = BufReader::new(stream_reader);
            loop {
                tokio::select! {
                    byte_read = reader.read_line(&mut message) => {
                        tracing::info!("Received message from {}: {}", address, message.trim_end());
                        if byte_read.unwrap() == 0 {
                            break;
                        }
                        tx.send((message.clone(),address)).unwrap();
                        message.clear();
                    }
                    received_message = rx.recv() => {

                        let (received_message, receiver_address) = received_message.unwrap();
                        if address != receiver_address {
                            tracing::info!("Forwarding message to {}: {}", address, received_message.trim_end());
                            stream_writer
                                .write_all(received_message.as_bytes())
                                .await
                                .unwrap();
                        }
                    }
                    _ = token.cancelled() => {
                        tracing::info!("Cleaning up...");
                        return;
                    }
                }
            }
        });
    }
}
