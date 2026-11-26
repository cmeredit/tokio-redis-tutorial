use tokio::io;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> io::Result<()> {
    // Listen on loopback on 6142
    let listener = TcpListener::bind("127.0.0.1:6142").await?;

    // For each connection, copy data straight back
    // Do this using Tokio copy utilities
    loop {
        let (mut socket, _) = listener.accept().await?;

        tokio::spawn(async move {
            todo!("Implement");

        });
    }
}