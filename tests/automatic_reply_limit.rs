use std::io::{self, Cursor, Read, Write};
use tungstenite::{
    protocol::{Role, WebSocketConfig},
    Error, Message, WebSocket,
};

#[derive(Default)]
struct Wire {
    incoming: Cursor<Vec<u8>>,
    outgoing: Vec<u8>,
    stalled: bool,
    fail_flush: bool,
    flushed: bool,
}

impl Read for Wire {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.incoming.read(bytes)
    }
}

impl Write for Wire {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.stalled {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.outgoing.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.fail_flush {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        self.flushed = true;
        Ok(())
    }
}

fn peer_control(role: Role, opcode: u8, payload: &[u8]) -> Vec<u8> {
    let mask = [1, 2, 3, 4];
    let mut bytes = vec![0x80 | opcode, payload.len() as u8];
    if role == Role::Server {
        bytes[1] |= 0x80;
        bytes.extend_from_slice(&mask);
        bytes.extend(payload.iter().enumerate().map(|(index, byte)| byte ^ mask[index % 4]));
    } else {
        bytes.extend_from_slice(payload);
    }
    bytes
}

fn socket(role: Role, maximum: usize, incoming: Vec<u8>) -> WebSocket<Wire> {
    WebSocket::from_raw_socket(
        Wire { incoming: Cursor::new(incoming), stalled: true, ..Wire::default() },
        role,
        Some(WebSocketConfig::default().write_buffer_size(1).max_write_buffer_size(maximum)),
    )
}

fn header(role: Role) -> usize {
    if role == Role::Client {
        6
    } else {
        2
    }
}

#[test]
fn automatic_pong_overflow_is_distinct_from_a_refused_application_frame() {
    for role in [Role::Client, Role::Server] {
        let maximum = 2 * (header(role) + 1);
        let ping = peer_control(role, 9, b"x");
        let mut socket = socket(role, maximum, ping.repeat(3));
        assert!(matches!(
            socket.write(Message::binary(vec![0; maximum])),
            Err(Error::WriteBufferFull(_))
        ));
        assert!(matches!(socket.read(), Ok(Message::Ping(_))));
        assert!(matches!(socket.read(), Ok(Message::Ping(_))));
        assert!(matches!(
            socket.read(),
            Err(Error::AutomaticReplyWriteBufferFull { maximum: limit, received_close: None })
                if limit == maximum
        ));
        assert!(!socket.can_read() && !socket.can_write());
        assert!(socket.get_ref().outgoing.is_empty());
    }
}

#[test]
fn automatic_close_overflow_preserves_the_original_close() {
    for role in [Role::Client, Role::Server] {
        let maximum = 2 * (header(role) + 1);
        let mut incoming = peer_control(role, 9, b"x");
        incoming.extend(peer_control(role, 8, b"\x03\xe8reason"));
        let mut socket = socket(role, maximum, incoming);
        assert!(matches!(socket.read(), Ok(Message::Ping(_))));
        assert!(matches!(
            socket.read(),
            Err(Error::AutomaticReplyWriteBufferFull {
                maximum: limit,
                received_close: Some(close)
            }) if limit == maximum && close.as_ref().as_ref().is_some_and(|close|
                u16::from(close.code) == 1000 && close.reason == "reason"
            )
        ));
        assert!(socket.get_ref().outgoing.is_empty());
    }
}

#[test]
fn admitted_close_survives_pending_io_and_requires_transport_flush() {
    for role in [Role::Client, Role::Server] {
        let payload = b"\x03\xe8reason";
        let maximum = header(role) + payload.len();
        let mut socket = socket(role, maximum, peer_control(role, 8, payload));
        assert!(matches!(socket.read(), Ok(Message::Close(Some(_)))));
        // The input is now EOF. It cannot certify a pending write.
        assert!(
            matches!(socket.read(), Err(Error::Io(error)) if error.kind() == io::ErrorKind::WouldBlock)
        );
        socket.get_mut().stalled = false;
        socket.get_mut().fail_flush = true;
        assert!(
            matches!(socket.flush(), Err(Error::Io(error)) if error.kind() == io::ErrorKind::BrokenPipe)
        );
        socket.get_mut().fail_flush = false;
        match role {
            Role::Client => socket.flush().unwrap(),
            Role::Server => assert!(matches!(socket.flush(), Err(Error::ConnectionClosed))),
        }
        let wire = socket.get_ref();
        assert!(wire.flushed);
        assert_eq!(wire.outgoing.len(), maximum);
        assert_eq!(wire.outgoing[0], 0x88);
    }
}

#[test]
fn crossing_ping_is_answered_before_peer_close() {
    for role in [Role::Client, Role::Server] {
        for maximum in [128, usize::MAX] {
            let mut ws = socket(role, maximum, peer_control(role, 9, b"abc"));
            ws.get_mut().stalled = false;
            ws.close(None).unwrap();
            ws.get_mut().outgoing.clear();
            assert_eq!(ws.read().unwrap(), Message::Ping("abc".into()));
            ws.flush().unwrap();
            let other = if role == Role::Client { Role::Server } else { Role::Client };
            let mut peer = socket(other, maximum, ws.get_ref().outgoing.clone());
            assert_eq!(peer.read().unwrap(), Message::Pong("abc".into()));
        }
    }
}
