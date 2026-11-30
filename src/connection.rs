use mini_redis::{Frame, Result};
use tokio::net::TcpStream;

pub struct Connection {
    stream: TcpStream,
}

impl Connection {

    // Reads a complete frame from the stream.
    // Waits for a complete frame even if one isn't immediately available.
    // Returns Ok(None) if stream closes.
    pub async fn read_frame(&mut self) -> Result<Option<Frame>> {
        Ok(None)
    }

    // Writes the frame to the stream.
    pub async fn write_frame(&mut self, frame: &Frame) -> Result<()> {
        Ok(())
    }

}