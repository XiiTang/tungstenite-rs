//! Verifies that automatic pong and close replies are written in full, even if they
//! did not fit the write buffer or the stream blocked when they were first written.

use std::io::{self, Cursor, Read, Write};
use tungstenite::{
    error::Error,
    protocol::{
        frame::{
            coding::{Control, Data, OpCode},
            FrameHeader,
        },
        Role, WebSocketConfig,
    },
    Message, WebSocket,
};

/// `Read`/`Write` mock.
/// * Reads `incoming`, then returns `WouldBlock`.
/// * Writes accept up to `write_limit` more bytes, then return `WouldBlock`.
#[derive(Debug, Default)]
struct MockStream {
    incoming: Cursor<Vec<u8>>,
    written: Vec<u8>,
    write_limit: Option<usize>,
}

impl Read for MockStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self.incoming.read(buf)? {
            0 => Err(io::Error::new(io::ErrorKind::WouldBlock, "nothing else to read")),
            n => Ok(n),
        }
    }
}
impl Write for MockStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let len = match self.write_limit {
            Some(0) => return Err(io::Error::new(io::ErrorKind::WouldBlock, "try again")),
            Some(limit) => buf.len().min(limit),
            None => buf.len(),
        };
        self.write_limit = self.write_limit.map(|limit| limit - len);
        self.written.write(&buf[..len])
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Opcodes of the frames written to the stream.
fn written_opcodes(written: &[u8]) -> Vec<OpCode> {
    let mut cursor = Cursor::new(written);
    let mut opcodes = Vec::new();
    while let Some((header, len)) = FrameHeader::parse(&mut cursor).unwrap() {
        opcodes.push(header.opcode);
        cursor.set_position(cursor.position() + len);
    }
    assert_eq!(cursor.position() as usize, written.len(), "Trailing data {written:?}");
    opcodes
}

/// Leaves a binary frame with `payload_len` bytes of payload in the write buffer.
fn fill_write_buffer(ws: &mut WebSocket<MockStream>, payload_len: usize) {
    ws.get_mut().write_limit = Some(0);
    let err = ws.write(Message::Binary(vec![0; payload_len].into())).unwrap_err();
    assert!(
        matches!(err, Error::Io(ref err) if err.kind() == io::ErrorKind::WouldBlock),
        "Unexpected write err {err:?}",
    );
    ws.get_mut().write_limit = None;
}

fn config() -> WebSocketConfig {
    WebSocketConfig::default().write_buffer_size(0).max_write_buffer_size(64)
}

#[test]
fn flush_writes_pong_that_did_not_fit() {
    let incoming = Cursor::new(vec![0x89, 0x00]); // ping
    let stream = MockStream { incoming, ..MockStream::default() };
    let mut ws = WebSocket::from_raw_socket(stream, Role::Client, Some(config()));

    // A masked 55 byte payload takes 61 bytes, leaving no room for the 6 byte pong.
    fill_write_buffer(&mut ws, 55);
    assert!(matches!(ws.read().unwrap(), Message::Ping(_)));

    ws.flush().unwrap();
    assert_eq!(
        written_opcodes(&ws.get_ref().written),
        [OpCode::Data(Data::Binary), OpCode::Control(Control::Pong)]
    );
}

#[test]
fn server_writes_close_reply_that_did_not_fit() {
    let incoming = Cursor::new(vec![0x88, 0x82, 0, 0, 0, 0, 0x03, 0xe8]); // masked close 1000
    let stream = MockStream { incoming, ..MockStream::default() };
    let mut ws = WebSocket::from_raw_socket(stream, Role::Server, Some(config()));

    // A 60 byte payload takes 62 bytes, leaving no room for the 4 byte close reply.
    fill_write_buffer(&mut ws, 60);
    assert!(matches!(ws.read().unwrap(), Message::Close(Some(_))));

    let err = ws.read().unwrap_err();
    assert!(matches!(err, Error::ConnectionClosed), "Unexpected read err {err:?}");
    assert_eq!(
        written_opcodes(&ws.get_ref().written),
        [OpCode::Data(Data::Binary), OpCode::Control(Control::Close)]
    );
}

#[test]
fn server_writes_close_reply_that_blocked_part_way() {
    let incoming = Cursor::new(vec![0x88, 0x82, 0, 0, 0, 0, 0x03, 0xe8]); // masked close 1000
    let stream = MockStream { incoming, ..MockStream::default() };
    let mut ws = WebSocket::from_raw_socket(stream, Role::Server, None);

    assert!(matches!(ws.read().unwrap(), Message::Close(Some(_))));

    // The stream takes the first 2 bytes of the 4 byte close reply, then blocks.
    ws.get_mut().write_limit = Some(2);
    let err = ws.flush().unwrap_err();
    assert!(
        matches!(err, Error::Io(ref err) if err.kind() == io::ErrorKind::WouldBlock),
        "Unexpected flush err {err:?}",
    );

    ws.get_mut().write_limit = None;
    let err = ws.read().unwrap_err();
    assert!(matches!(err, Error::ConnectionClosed), "Unexpected read err {err:?}");
    assert_eq!(ws.get_ref().written, [0x88, 0x02, 0x03, 0xe8]);
}

#[test]
fn read_writes_pong_that_blocked_part_way() {
    let incoming = Cursor::new(vec![0x89, 0x00]); // ping
    let stream = MockStream { incoming, ..MockStream::default() };
    let mut ws = WebSocket::from_raw_socket(stream, Role::Client, None);

    assert!(matches!(ws.read().unwrap(), Message::Ping(_)));

    // The stream takes the first 3 bytes of the 6 byte masked pong, then blocks.
    ws.get_mut().write_limit = Some(3);
    let err = ws.flush().unwrap_err();
    assert!(
        matches!(err, Error::Io(ref err) if err.kind() == io::ErrorKind::WouldBlock),
        "Unexpected flush err {err:?}",
    );

    ws.get_mut().write_limit = None;
    let err = ws.read().unwrap_err();
    assert!(
        matches!(err, Error::Io(ref err) if err.kind() == io::ErrorKind::WouldBlock),
        "Unexpected read err {err:?}",
    );
    assert_eq!(written_opcodes(&ws.get_ref().written), [OpCode::Control(Control::Pong)]);
}
