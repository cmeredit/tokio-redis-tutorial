use tokio::io;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> io::Result<()> {
    // Listen on loopback on 6142
    let listener = TcpListener::bind("127.0.0.1:6142").await?;

    // For each connection, copy data straight back
    // Do this using Tokio copy utilities
    loop {
        let (mut socket, _) = listener.accept().await?;

        // In src/main/echo-server-copy.rs, we use Tokio's nice io::copy
        // Here, we're going to manually read into a buffer and write back.
        // This is more complicated because we need to keep track of whether there's more data
        tokio::spawn(async move {
            // 1kB buffer
            let mut buf = vec![0; 1024];

            // Keep reading into the buffer and writing back (until no more data or error)
            loop {
                // If we got some data, write it back.
                // If the socket closes, or we ever get an error, give up.
                match socket.read(&mut buf).await {
                    // Connection has closed! Done!
                    Ok(0) => return,
                    // We read n bytes into the buffer
                    Ok(n) => {
                        // Try to write our buffered data back to the socket
                        if socket.write_all(&buf[..n]).await.is_err() {
                            // ... And if there's a socket error, we give up again
                            return;
                        }
                    }
                    // Something went wrong
                    Err(_) => {
                        // Leave it to the client to solve this.
                        return;
                    }
                }
            }
        });
    }
}
