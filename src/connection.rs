use bytes::BytesMut;
use mini_redis::{Frame, Result};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

pub struct Connection {
    stream: TcpStream,
    buffer: BytesMut,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Connection {
        Connection {
            stream,
            // 4 kilobytes
            buffer: BytesMut::with_capacity(1024usize * 4),
        }
    }

    // Reads a complete frame from the stream.
    // Waits for a complete frame even if one isn't immediately available.
    // Returns Ok(None) if stream closes.
    //
    // We buffer all bytes we read. That way, if we read more than a complete frame, we don't
    // trash the extra data.
    pub async fn read_frame(&mut self) -> Result<Option<Frame>> {
        loop {
            // Try to parse a frame from the buffered data.
            // If parse_frame errors out, pass it up to the caller.
            // If we get Ok(None), then we just haven't gotten enough data yet.
            // If we get Ok(Some(frame)), then we are good to go!
            if let Some(frame) = self.parse_frame()? {
                return Ok(Some(frame));
            }

            // If we made it to this point, we're just waiting on more data.
            // We just need to try to read some more.
            //
            // read_buf returns the number of bytes read (wrapped in Result)
            // 0 bytes = stream is closed
            if 0 == self.stream.read_buf(&mut self.buffer).await? {
                // Stream has closed and we don't have enough data.
                //
                // If we've buffered data, this is an error
                // (connection closed midway through sending a frame)
                //
                // If we haven't buffered any data yet, then this is fine.

                return if self.buffer.is_empty() {
                    Ok(None)
                } else {
                    Err("Connection closed after sending partial frame".into())
                };
            }
        }
    }

    fn parse_frame(&mut self) -> Result<Option<Frame>> {
        unimplemented!("")
    }

    // Writes the frame to the stream.
    pub async fn write_frame(&mut self, frame: &Frame) -> Result<()> {
        unimplemented!("")
    }
}
