//! Utilities to work with raw WebSocket frames.

pub mod coding;

#[allow(clippy::module_inception)]
mod frame;
mod mask;
mod utf8;

pub use self::{
    frame::{CloseFrame, Frame, FrameHeader},
    utf8::Utf8Bytes,
};

use crate::{
    error::{CapacityError, Error, ProtocolError, Result},
    protocol::frame::mask::apply_mask,
    Message,
};
use bytes::BytesMut;
use coding::{Data, OpCode};
use log::*;
use std::io::{self, Cursor, Error as IoError, ErrorKind as IoErrorKind, Read, Write};

/// Read buffer size used for `FrameSocket`.
const READ_BUF_LEN: usize = 128 * 1024;

/// A reader and writer for WebSocket frames.
#[derive(Debug)]
pub struct FrameSocket<Stream> {
    /// The underlying network stream.
    stream: Stream,
    /// Codec for reading/writing frames.
    codec: FrameCodec,
}

impl<Stream> FrameSocket<Stream> {
    /// Create a new frame socket.
    pub fn new(stream: Stream) -> Self {
        FrameSocket { stream, codec: FrameCodec::new(READ_BUF_LEN) }
    }

    /// Create a new frame socket from partially read data.
    pub fn from_partially_read(stream: Stream, part: Vec<u8>) -> Self {
        FrameSocket { stream, codec: FrameCodec::from_partially_read(part, READ_BUF_LEN) }
    }

    /// Extract a stream from the socket.
    pub fn into_inner(self) -> (Stream, BytesMut) {
        (self.stream, self.codec.in_buffer)
    }

    /// Returns a shared reference to the inner stream.
    pub fn get_ref(&self) -> &Stream {
        &self.stream
    }

    /// Returns a mutable reference to the inner stream.
    pub fn get_mut(&mut self) -> &mut Stream {
        &mut self.stream
    }
}

impl<Stream> FrameSocket<Stream>
where
    Stream: Read,
{
    /// Read a frame from stream.
    pub fn read(&mut self, max_size: Option<usize>) -> Result<Option<Frame>> {
        self.codec.read_frame(&mut self.stream, max_size, false, true, None)
    }
}

impl<Stream> FrameSocket<Stream>
where
    Stream: Write,
{
    /// Writes and immediately flushes a frame.
    /// Equivalent to calling [`write`](Self::write) then [`flush`](Self::flush).
    pub fn send(&mut self, frame: Frame) -> Result<()> {
        self.write(frame)?;
        self.flush()
    }

    /// Write a frame to stream.
    ///
    /// A subsequent call should be made to [`flush`](Self::flush) to flush writes.
    ///
    /// This function guarantees that the frame is queued unless [`Error::WriteBufferFull`]
    /// is returned.
    /// In order to handle WouldBlock or Incomplete, call [`flush`](Self::flush) afterwards.
    pub fn write(&mut self, frame: Frame) -> Result<()> {
        self.codec.buffer_frame(&mut self.stream, frame)
    }

    /// Flush writes.
    pub fn flush(&mut self) -> Result<()> {
        self.codec.write_out_buffer(&mut self.stream)?;
        Ok(self.stream.flush()?)
    }
}

/// A codec for WebSocket frames.
#[derive(Debug)]
pub(super) struct FrameCodec {
    /// Buffer to read data from the stream.
    in_buffer: BytesMut,
    in_buf_max_read: usize,
    /// Buffer to send packets to the network.
    out_buffer: Vec<u8>,
    /// Capacity limit for `out_buffer`.
    max_out_buffer_len: usize,
    /// Buffer target length to reach before writing to the stream
    /// on calls to `buffer_frame`.
    ///
    /// Setting this to non-zero will buffer small writes from hitting
    /// the stream.
    out_buffer_write_len: usize,
    /// Header and remaining size of the incoming packet being processed.
    header: Option<(FrameHeader, u64)>,
    // Declared total of a fragmented message, checked once per wire header.
    fragmented: Option<u64>,
}

impl FrameCodec {
    /// Create a new frame codec.
    pub(super) fn new(in_buf_len: usize) -> Self {
        Self {
            in_buffer: BytesMut::with_capacity(in_buf_len),
            in_buf_max_read: in_buf_len.max(FrameHeader::MAX_SIZE),
            out_buffer: <_>::default(),
            max_out_buffer_len: usize::MAX,
            out_buffer_write_len: 0,
            header: None,
            fragmented: None,
        }
    }

    /// Create a new frame codec from partially read data.
    pub(super) fn from_partially_read(part: Vec<u8>, min_in_buf_len: usize) -> Self {
        let mut in_buffer = BytesMut::from_iter(part);
        in_buffer.reserve(min_in_buf_len.saturating_sub(in_buffer.len()));
        Self {
            in_buffer,
            in_buf_max_read: min_in_buf_len.max(FrameHeader::MAX_SIZE),
            out_buffer: <_>::default(),
            max_out_buffer_len: usize::MAX,
            out_buffer_write_len: 0,
            header: None,
            fragmented: None,
        }
    }

    /// Sets a maximum size for the out buffer.
    pub(super) fn set_max_out_buffer_len(&mut self, max: usize) {
        self.max_out_buffer_len = max;
    }

    /// Sets [`Self::buffer_frame`] buffer target length to reach before
    /// writing to the stream.
    pub(super) fn set_out_buffer_write_len(&mut self, len: usize) {
        self.out_buffer_write_len = len;
    }

    fn admit_header(
        &mut self,
        h: &FrameHeader,
        len: u64,
        width: usize,
        server: bool,
        accept_unmasked: bool,
        limits: (usize, usize, bool),
    ) -> Result<()> {
        let (frame_limit, message_limit, deflate) = limits;
        if len > i64::MAX as u64 || h.len(len) != width {
            return Err(ProtocolError::InvalidPayloadLength.into());
        }
        if server && !accept_unmasked && h.mask.is_none() {
            return Err(ProtocolError::UnmaskedFrameFromClient.into());
        }
        if !server && h.mask.is_some() {
            return Err(ProtocolError::MaskedFrameFromServer.into());
        }
        let initial = matches!(h.opcode, OpCode::Data(Data::Text | Data::Binary));
        if h.rsv2 || h.rsv3 || (h.rsv1 && !(deflate && initial)) {
            return Err(ProtocolError::NonZeroReservedBits.into());
        }
        let OpCode::Data(data) = h.opcode else {
            if !h.is_final {
                return Err(ProtocolError::FragmentedControlFrame.into());
            }
            if len > 125 {
                return Err(ProtocolError::ControlFrameTooBig.into());
            }
            return Ok(());
        };
        let prior = match (data, self.fragmented) {
            (Data::Continue, Some(total)) => total,
            (Data::Continue, None) => return Err(ProtocolError::UnexpectedContinueFrame.into()),
            (_, Some(_)) => return Err(ProtocolError::ExpectedFragment(data).into()),
            (_, None) => 0,
        };
        if len > frame_limit as u64 {
            return Err(CapacityError::PayloadTooLong {
                size: len,
                maximum: frame_limit,
                frame: true,
            }
            .into());
        }
        let total = prior.saturating_add(len);
        if total > message_limit as u64 {
            return Err(CapacityError::PayloadTooLong {
                size: total,
                maximum: message_limit,
                frame: false,
            }
            .into());
        }
        self.fragmented = (!h.is_final).then_some(total);
        Ok(())
    }

    /// Read a frame or the next available data slice.
    pub(super) fn read_frame(
        &mut self,
        stream: &mut impl Read,
        max_size: Option<usize>,
        unmask: bool,
        accept_unmasked: bool,
        incremental: Option<(usize, bool)>,
    ) -> Result<Option<Frame>> {
        let max_size = max_size.unwrap_or(usize::MAX);
        loop {
            if self.header.is_none() {
                let mut cursor = Cursor::new(&self.in_buffer);
                if let Some((header, len)) = FrameHeader::parse(&mut cursor)? {
                    let width = cursor.position() as usize;
                    if let Some((limit, deflate)) = incremental {
                        self.admit_header(
                            &header,
                            len,
                            width,
                            unmask,
                            accept_unmasked,
                            (max_size, limit, deflate),
                        )?;
                    } else if len > max_size as u64 {
                        return Err(CapacityError::MessageTooLong {
                            size: usize::try_from(len).unwrap_or(usize::MAX),
                            max_size,
                        }
                        .into());
                    }
                    bytes::Buf::advance(&mut self.in_buffer, width);
                    if incremental.is_none() {
                        self.in_buffer.reserve(len as usize);
                    }
                    self.header = Some((header, len));
                }
            }
            if let Some((header, len)) = &self.header {
                let sliced = incremental.is_some() && matches!(header.opcode, OpCode::Data(_));
                if *len <= self.in_buffer.len() as u64 || (sliced && !self.in_buffer.is_empty()) {
                    let (mut header, len) = self.header.take().unwrap();
                    let n = if sliced {
                        (len as usize).min(self.in_buffer.len()).min(64 * 1024)
                    } else {
                        len as usize
                    };
                    if (n as u64) < len {
                        let mut next = header.clone();
                        next.opcode = OpCode::Data(Data::Continue);
                        next.rsv1 = false;
                        if let Some(mask) = &mut next.mask {
                            mask.rotate_left(n % 4);
                        }
                        self.header = Some((next, len - n as u64));
                        header.is_final = false;
                    }
                    let mut payload = self.in_buffer.split_to(n);
                    if unmask {
                        if let Some(mask) = header.mask.take() {
                            apply_mask(&mut payload, mask);
                        } else if !accept_unmasked {
                            return Err(ProtocolError::UnmaskedFrameFromClient.into());
                        }
                    }
                    return Ok(Some(Frame::from_payload(header, payload.freeze())));
                }
            }
            let room = match &self.header {
                None => FrameHeader::MAX_SIZE,
                Some((h, n)) if matches!(h.opcode, OpCode::Control(_)) => *n as usize,
                Some(_) => self.in_buf_max_read,
            };
            if incremental.is_some() && self.in_buffer.capacity() < room {
                // Avoid sharing the next fill with a retained prior slice.
                let mut fresh = BytesMut::with_capacity(self.in_buf_max_read.max(room));
                fresh.extend_from_slice(&self.in_buffer);
                self.in_buffer = fresh;
            } else if self.header.is_none() {
                self.in_buffer.reserve(FrameHeader::MAX_SIZE);
            }
            if self.read_in(stream)? == 0 {
                return Ok(None);
            }
        }
    }

    /// Read into available `in_buffer` capacity.
    fn read_in(&mut self, stream: &mut impl Read) -> io::Result<usize> {
        let len = self.in_buffer.len();
        debug_assert!(self.in_buffer.capacity() > len);
        self.in_buffer.resize(self.in_buffer.capacity().min(len + self.in_buf_max_read), 0);
        let size = stream.read(&mut self.in_buffer[len..]);
        self.in_buffer.truncate(len + size.as_ref().copied().unwrap_or(0));
        size
    }

    /// Writes a frame into the `out_buffer`.
    /// If the out buffer size is over the `out_buffer_write_len` will also write
    /// the out buffer into the provided `stream`.
    ///
    /// To ensure buffered frames are written call [`Self::write_out_buffer`].
    ///
    /// May write to the stream, will **not** flush.
    pub(super) fn buffer_frame<Stream>(&mut self, stream: &mut Stream, frame: Frame) -> Result<()>
    where
        Stream: Write,
    {
        self.append_frame(frame)?;

        if self.out_buffer.len() > self.out_buffer_write_len {
            self.write_out_buffer(stream)
        } else {
            Ok(())
        }
    }

    pub(super) fn append_frame(&mut self, frame: Frame) -> Result<()> {
        if frame.len().saturating_add(self.out_buffer.len()) > self.max_out_buffer_len {
            return Err(Error::WriteBufferFull(Message::Frame(frame).into()));
        }

        trace!("writing frame {frame}");

        self.out_buffer.reserve(frame.len());
        frame.format_into_buf(&mut self.out_buffer).expect("Bug: can't write to vector");

        Ok(())
    }

    /// Writes the out_buffer to the provided stream.
    ///
    /// Does **not** flush.
    pub(super) fn write_out_buffer<Stream>(&mut self, stream: &mut Stream) -> Result<()>
    where
        Stream: Write,
    {
        while !self.out_buffer.is_empty() {
            let len = stream.write(&self.out_buffer)?;
            if len == 0 {
                // This is the same as "Connection reset by peer"
                return Err(IoError::new(
                    IoErrorKind::ConnectionReset,
                    "Connection reset while sending",
                )
                .into());
            }
            self.out_buffer.drain(0..len);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {

    use crate::error::{CapacityError, Error};

    use super::{Frame, FrameSocket};

    use std::io::Cursor;

    #[test]
    fn read_frames() {
        env_logger::init();

        let raw = Cursor::new(vec![
            0x82, 0x07, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x82, 0x03, 0x03, 0x02, 0x01,
            0x99,
        ]);
        let mut sock = FrameSocket::new(raw);

        assert_eq!(
            sock.read(None).unwrap().unwrap().into_payload(),
            &[0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07][..]
        );
        assert_eq!(sock.read(None).unwrap().unwrap().into_payload(), &[0x03, 0x02, 0x01][..]);
        assert!(sock.read(None).unwrap().is_none());

        let (_, rest) = sock.into_inner();
        assert_eq!(rest, vec![0x99]);
    }

    #[test]
    fn from_partially_read() {
        let raw = Cursor::new(vec![0x02, 0x03, 0x04, 0x05, 0x06, 0x07]);
        let mut sock = FrameSocket::from_partially_read(raw, vec![0x82, 0x07, 0x01]);
        assert_eq!(
            sock.read(None).unwrap().unwrap().into_payload(),
            &[0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07][..]
        );
    }

    #[test]
    fn write_frames() {
        let mut sock = FrameSocket::new(Vec::new());

        let frame = Frame::ping(vec![0x04, 0x05]);
        sock.send(frame).unwrap();

        let frame = Frame::pong(vec![0x01]);
        sock.send(frame).unwrap();

        let (buf, _) = sock.into_inner();
        assert_eq!(buf, vec![0x89, 0x02, 0x04, 0x05, 0x8a, 0x01, 0x01]);
    }

    #[test]
    fn parse_overflow() {
        let raw = Cursor::new(vec![
            0x83, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00,
        ]);
        let mut sock = FrameSocket::new(raw);
        let _ = sock.read(None); // should not crash
    }

    #[test]
    fn size_limit_hit() {
        let raw = Cursor::new(vec![0x82, 0x07, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07]);
        let mut sock = FrameSocket::new(raw);
        assert!(matches!(
            sock.read(Some(5)),
            Err(Error::Capacity(CapacityError::MessageTooLong { size: 7, max_size: 5 }))
        ));
    }
}

#[cfg(test)]
mod incremental_tests {
    use super::*;

    #[test]
    fn rsv1_requires_negotiation_and_an_initial_data_frame() {
        for (flag, head) in [(false, 0xc2), (true, 0xc9), (true, 0xc0), (true, 0xa1), (true, 0x91)]
        {
            let mut codec = FrameCodec::from_partially_read(vec![head, 0], 64);
            assert!(matches!(
                codec.read_frame(&mut io::empty(), None, false, false, Some((64, flag))),
                Err(Error::Protocol(ProtocolError::NonZeroReservedBits))
            ));
        }
        let mut codec = FrameCodec::from_partially_read(vec![0x41, 2, 1], 64);
        let first =
            codec.read_frame(&mut Paused, None, false, false, Some((64, true))).unwrap().unwrap();
        assert!(first.header().rsv1);
        let mut rest = &[2, 0xc0, 0][..];
        let tail =
            codec.read_frame(&mut rest, None, false, false, Some((64, true))).unwrap().unwrap();
        assert!(!tail.header().rsv1);
        assert!(matches!(
            codec.read_frame(&mut rest, None, false, false, Some((64, true))),
            Err(Error::Protocol(ProtocolError::NonZeroReservedBits))
        ));
    }

    #[test]
    fn masked_slices_survive_pauses_and_preserve_fin() {
        for split in 1..8 {
            let mut head = vec![0x82, 0x88, 1, 2, 3, 4];
            let mut body = b"abcdefgh".to_vec();
            apply_mask(&mut body, [1, 2, 3, 4]);
            head.extend_from_slice(&body[..split]);
            let mut codec = FrameCodec::from_partially_read(head, 128);
            let mut read = |input: &mut dyn Read| {
                codec.read_frame(&mut &mut *input, Some(8), true, false, Some((8, false)))
            };
            let mut paused = Paused;
            let first = read(&mut paused).unwrap().unwrap();
            assert_eq!(first.payload(), &b"abcdefgh"[..split]);
            assert!(!first.header().is_final);
            assert!(
                matches!(read(&mut paused),Err(Error::Io(e)) if e.kind()==io::ErrorKind::WouldBlock)
            );
            let last = read(&mut &body[split..]).unwrap().unwrap();
            assert_eq!(last.payload(), &b"abcdefgh"[split..]);
            assert_eq!(last.header().opcode, OpCode::Data(Data::Continue));
            assert!(last.header().is_final);
        }
    }
    struct Paused;
    impl Read for Paused {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::ErrorKind::WouldBlock.into())
        }
    }

    #[test]
    fn advertised_length_never_reserves_data() {
        let mut codec = FrameCodec::new(65536);
        let mut input = &[0x82, 127, 0, 0, 0, 0, 16, 0, 0, 0, 42][..];
        let first = codec
            .read_frame(&mut input, None, false, false, Some((1 << 28, false)))
            .unwrap()
            .unwrap();
        assert_eq!(first.payload(), &[42]);
        assert!(!first.header().is_final);
        assert!(codec.in_buffer.capacity() <= 65536);
        for header in [
            &[130, 126, 0, 125][..],
            &[130, 127, 0, 0, 0, 0, 0, 0, 255, 255],
            &[130, 127, 128, 0, 0, 0, 0, 0, 0, 0],
        ] {
            let mut codec = FrameCodec::new(128);
            assert!(matches!(
                codec.read_frame(&mut &header[..], None, false, false, Some((1, false))),
                Err(Error::Protocol(ProtocolError::InvalidPayloadLength))
            ));
        }
    }

    #[test]
    fn controls_do_not_consume_message_budget() {
        let mut codec = FrameCodec::new(128);
        let mut input = &[1, 1, 65, 137, 2, 11, 12, 128, 0, 2, 1, 66, 128, 1][..];
        let mut read = || codec.read_frame(&mut input, Some(1), false, false, Some((1, false)));
        assert_eq!(read().unwrap().unwrap().payload(), &[65]);
        assert_eq!(read().unwrap().unwrap().payload(), &[11, 12]);
        let fin = read().unwrap().unwrap();
        assert!(fin.header().is_final && fin.payload().is_empty());
        assert_eq!(read().unwrap().unwrap().payload(), &[66]);
        assert!(matches!(
            read(),
            Err(Error::Capacity(CapacityError::PayloadTooLong {
                size: 2,
                maximum: 1,
                frame: false
            }))
        ));
    }
}
