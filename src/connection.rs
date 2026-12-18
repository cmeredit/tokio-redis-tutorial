use bytes::{Buf, BytesMut};
use mini_redis::{Frame, Result};
use std::io::Cursor;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;

pub struct Connection {
    // Set up buffered writes instead of direct writes.
    // See https://tokio.rs/tokio/tutorial/framing#parsing
    stream: BufWriter<TcpStream>,
    buffer: BytesMut,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Connection {
        Connection {
            stream: BufWriter::new(stream),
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
        let mut buf = Cursor::new(&self.buffer[..]);

        // Frame::check from mini-redis is what actually looks at the bytes.
        // If you're asking "Wait, where do we actually do our manual checks?",
        // that's where you want to look.
        //
        // When implementing your own protocol, this is one place you'll need to
        // do your own stuff!
        match Frame::check(&mut buf) {
            Ok(_) => {
                // A frame is ready!

                // buf.position() - current cursor position.
                // Since we reset this every time we parse a frame, this
                // points at the end of the frame data.
                let len = buf.position() as usize;

                // Parse the frame.
                // We need to reset the cursor position for Frame::parse to work correctly
                // E.g., Frame::parse calls Frame::get_line, which starts its read from the cursor position.
                buf.set_position(0);
                let frame = Frame::parse(&mut buf)?;

                // Discard the buffered frame bytes
                self.buffer.advance(len);

                Ok(Some(frame))
            }
            // Not enough data has been buffered.
            // We indicate this to callers by returning an Ok result, but with None
            Err(mini_redis::frame::Error::Incomplete) => Ok(None),
            // ... But if we get a "real" error, pass it up.
            Err(e) => Err(e.into()),
        }
    }

    // Writes the frame to the stream.
    pub async fn write_frame(&mut self, frame: &Frame) -> Result<()> {
        // In each case, write the marker byte, the contents, and end of line/frame
        match frame {
            Frame::Simple(val) => {
                self.stream.write_u8(b'+').await?;
                self.stream.write_all(val.as_bytes()).await?;
                self.stream.write_all(b"\r\n").await?;
            }
            Frame::Error(val) => {
                self.stream.write_u8(b'-').await?;
                self.stream.write_all(val.as_bytes()).await?;
                self.stream.write_all(b"\r\n").await?;
            }
            Frame::Integer(val) => {
                self.stream.write_u8(b':').await?;
                self.write_decimal(*val).await?;
            }
            Frame::Bulk(val) => {
                let len = val.len();
                self.stream.write_u8(b'$').await?;
                self.write_decimal(len as u64).await?;
                self.stream.write_all(val).await?;
                self.stream.write_all(b"\r\n").await?;
            }
            Frame::Null => {
                // Since we know the entire message, write it all at once.
                self.stream.write_all(b"$-1\r\n").await?;
            }
            Frame::Array(_) => {
                unimplemented!()
            }
        }

        // I don't really know how to handle the flush failing
        self.stream.flush().await?;

        Ok(())
    }

    // Yoinked this straight from the tutorial repo
    // https://github.com/tokio-rs/mini-redis/blob/tutorial/src/connection.rs#L223-L238
    async fn write_decimal(&mut self, val: u64) -> tokio::io::Result<()> {
        use std::io::Write;

        // Convert the value to a string
        let mut buf = [0u8; 12];
        let mut buf = Cursor::new(&mut buf[..]);
        write!(&mut buf, "{}", val)?;

        let pos = buf.position() as usize;
        self.stream.write_all(&buf.get_ref()[..pos]).await?;
        self.stream.write_all(b"\r\n").await?;

        Ok(())
    }
}
