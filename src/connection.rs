use mini_redis::{Frame, Result};
use tokio::net::TcpStream;
use bytes::BytesMut;

pub struct Connection {
    stream: TcpStream,
    buffer: BytesMut,
}

impl Connection {

    pub fn new(stream: TcpStream) -> Connection {
        Connection {
            stream,
            // 4 kilobytes
            buffer: BytesMut::with_capacity(1024usize * 4)
        }
    }

    // Reads a complete frame from the stream.
    // Waits for a complete frame even if one isn't immediately available.
    // Returns Ok(None) if stream closes.
    //
    // We buffer all bytes we read. That way, if we read more than a complete frame, we don't
    // trash the extra data.
    pub async fn read_frame(&mut self) -> Result<Option<Frame>> {
        Ok(None)
    }

    // Writes the frame to the stream.
    pub async fn write_frame(&mut self, frame: &Frame) -> Result<()> {
        Ok(())
    }

}