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
            // Split the socket into a reader and writer
            // Note - these need to stay in the same task
            let (mut reader, mut writer) = socket.split();

            // tokio::io lets us copy the reader contents straight back to the writer!
            if io::copy(&mut reader, &mut writer).await.is_err() {
                eprintln!("Failed to copy!");
            }
        });
    }
}
