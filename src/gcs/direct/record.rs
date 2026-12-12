//! ALTSRP_GCM_AES128_REKEY records for an authenticated peer

use std::io::{self, ErrorKind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use bytes::{Buf, BufMut, BytesMut};
use ring::{
    aead::{AES_128_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
    hmac,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use zeroize::{Zeroize, Zeroizing};

const HEADER: usize = 8;
const TAG: usize = 16;
const OVERHEAD: usize = HEADER + TAG;
const MAX_SEND: usize = 65536;
const MAX_LEN: usize = 1 << 20;
const READ_CHUNK: usize = 128 << 10;

fn invalid() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidData,
        "invalid ALTS record or exhausted key",
    )
}

struct Epoch {
    number: u64,
    key: LessSafeKey,
}

struct Direction {
    secret: Arc<Zeroizing<[u8; 44]>>,
    counter: Option<u64>,
    side: u8,
    epoch: Option<Epoch>,
}

impl Direction {
    fn new(side: u8, secret: Arc<Zeroizing<[u8; 44]>>) -> Self {
        Self {
            secret,
            counter: Some(0),
            side,
            epoch: None,
        }
    }

    // the last nonce is usable exactly once, then exhaustion is permanent
    fn apply<T>(
        &mut self,
        operation: impl FnOnce(&LessSafeKey, Nonce) -> io::Result<T>,
    ) -> io::Result<T> {
        let n = self.counter.ok_or_else(invalid)?;
        let mut nonce = [0; 12];
        nonce[..8].copy_from_slice(&n.to_le_bytes());
        nonce[11] = self.side;
        let number = n >> 16;
        if self
            .epoch
            .as_ref()
            .is_none_or(|epoch| epoch.number != number)
        {
            let mut info = [1; 7];
            info[..6].copy_from_slice(&nonce[2..8]);
            let kdf = hmac::Key::new(hmac::HMAC_SHA256, &self.secret[..32]);
            let digest = hmac::sign(&kdf, &info);
            let key =
                UnboundKey::new(&AES_128_GCM, &digest.as_ref()[..16]).map_err(|_| invalid())?;
            self.epoch = Some(Epoch {
                number,
                key: LessSafeKey::new(key),
            });
        }
        for (byte, mask) in nonce.iter_mut().zip(&self.secret[32..]) {
            *byte ^= mask;
        }
        let result = operation(
            &self.epoch.as_ref().expect("derived epoch").key,
            Nonce::assume_unique_for_key(nonce),
        )?;
        self.counter = n.checked_add(1);
        Ok(result)
    }
}

pub(super) struct AltsStream<S>(Option<Open<S>>);

struct Open<S> {
    io: S,
    // each half releases its own cipher, the last one erases the shared secret
    send: Option<Direction>,
    recv: Option<Direction>,
    payload_limit: usize,
    // pending always contains sealed bytes, never a request to seal again
    pending: BytesMut,
    incoming: BytesMut,
    verified: BytesMut,
}

impl<S> AltsStream<S> {
    pub(super) fn client(io: S, key: &[u8], max_frame: u32, leftover: &[u8]) -> io::Result<Self> {
        let total = match max_frame as usize {
            0 => MAX_SEND,
            1..4096 => return Err(invalid()),
            n => n.min(MAX_SEND),
        };
        // moving the stream between tasks must not copy the raw key
        let mut secret = Arc::new(Zeroizing::new([0; 44]));
        Arc::get_mut(&mut secret)
            .expect("unique allocation")
            .copy_from_slice(key.get(..44).ok_or_else(invalid)?);
        Ok(Self(Some(Open {
            io,
            send: Some(Direction::new(0, secret.clone())),
            recv: Some(Direction::new(0x80, secret)),
            payload_limit: total - OVERHEAD,
            pending: BytesMut::new(),
            incoming: BytesMut::from(leftover),
            verified: BytesMut::new(),
        })))
    }

    // dropping the whole transport also closes TCP and discards both keys on failure
    fn poll<T>(
        &mut self,
        f: impl FnOnce(&mut Open<S>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        let Some(open) = self.0.as_mut() else {
            return Poll::Ready(Err(ErrorKind::BrokenPipe.into()));
        };
        let result = f(open);
        if matches!(result, Poll::Ready(Err(_))) {
            self.0 = None;
        }
        result
    }
}

impl<S> Drop for Open<S> {
    fn drop(&mut self) {
        self.verified[..].zeroize();
        self.pending[..].zeroize();
    }
}

impl<S> Open<S> {
    fn seal(&mut self, data: &[u8]) -> io::Result<()> {
        self.pending.reserve(data.len() + OVERHEAD);
        self.pending
            .extend_from_slice(&((data.len() + 4 + TAG) as u32).to_le_bytes());
        self.pending.extend_from_slice(&6u32.to_le_bytes());
        self.pending.extend_from_slice(data);
        let tag = self
            .send
            .as_mut()
            .ok_or(ErrorKind::BrokenPipe)?
            .apply(|key, nonce| {
                key.seal_in_place_separate_tag(nonce, Aad::empty(), &mut self.pending[HEADER..])
                    .map_err(|_| invalid())
            })?;
        self.pending.extend_from_slice(tag.as_ref());
        Ok(())
    }

    fn open_record(&mut self) -> io::Result<bool> {
        if self.incoming.len() < 4 {
            return Ok(false);
        }
        let len = (&self.incoming[..4]).get_u32_le() as usize;
        if !(4 + TAG..=MAX_LEN).contains(&len)
            || self.incoming.get(4).is_some_and(|kind| *kind != 6)
        {
            return Err(invalid());
        }
        if self.incoming.len() < len + 4 {
            return Ok(false);
        }
        let mut frame = self.incoming.split_to(len + 4);
        frame.advance(HEADER);
        let size = self
            .recv
            .as_mut()
            .ok_or(ErrorKind::BrokenPipe)?
            .apply(|key, nonce| {
                key.open_in_place(nonce, Aad::empty(), &mut frame)
                    .map(|bytes| bytes.len())
                    .map_err(|_| invalid())
            })?;
        frame.truncate(size);
        self.verified = frame;
        Ok(true)
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for AltsStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if dst.remaining() == 0 || self.0.as_ref().is_some_and(|open| open.recv.is_none()) {
            return Poll::Ready(Ok(()));
        }
        self.poll(|open| {
            loop {
                if !open.verified.is_empty() {
                    let count = dst.remaining().min(open.verified.len());
                    dst.put_slice(&open.verified.split_to(count));
                    if open.verified.is_empty() {
                        // drop the slice reference so `incoming` can reclaim its allocation
                        open.verified = BytesMut::new();
                    }
                    return Poll::Ready(Ok(()));
                }
                if open.open_record()? {
                    // an authenticated empty record is not EOF
                    continue;
                }
                let read_cap = READ_CHUNK.min((MAX_LEN + 4).saturating_sub(open.incoming.len()));
                open.incoming.reserve(read_cap);
                let spare = open.incoming.spare_capacity_mut();
                let limit = spare.len().min(read_cap);
                let ptr = spare.as_ptr();
                let mut buf = ReadBuf::uninit(&mut spare[..limit]);
                ready!(Pin::new(&mut open.io).poll_read(cx, &mut buf))?;
                let filled = buf.filled().len();
                if filled == 0 {
                    return Poll::Ready(if open.incoming.is_empty() {
                        open.recv = None;
                        Ok(())
                    } else {
                        Err(ErrorKind::UnexpectedEof.into())
                    });
                }
                assert_eq!(
                    buf.filled().as_ptr().cast(),
                    ptr,
                    "inner AsyncRead replaced ReadBuf backing slice"
                );
                // SAFETY: `poll_read` initialized the first `filled` bytes at `ptr` within `spare[..limit]`
                unsafe {
                    open.incoming.advance_mut(filled);
                }
            }
        })
    }
}

impl<S: AsyncWrite + Unpin> Open<S> {
    fn drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while !self.pending.is_empty() {
            let n = ready!(Pin::new(&mut self.io).poll_write(cx, &self.pending))?;
            if n == 0 {
                return Poll::Ready(Err(ErrorKind::WriteZero.into()));
            }
            self.pending.advance(n);
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for AltsStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        src: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.0.as_ref().is_some_and(|open| open.send.is_none()) {
            return Poll::Ready(Err(ErrorKind::BrokenPipe.into()));
        }
        self.poll(|open| {
            ready!(open.drain(cx))?;
            let n = src.len().min(open.payload_limit);
            if n != 0 {
                open.seal(&src[..n])?;
                // the caller has transferred ownership even if the socket blocks
                if let Poll::Ready(result) = open.drain(cx) {
                    result?;
                }
            }
            Poll::Ready(Ok(n))
        })
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll(|open| {
            if open.send.is_none() {
                return Poll::Ready(Ok(()));
            }
            ready!(open.drain(cx))?;
            Pin::new(&mut open.io).poll_flush(cx)
        })
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.as_mut().poll_flush(cx))?;
        self.poll(|open| {
            if open.send.is_some() {
                ready!(Pin::new(&mut open.io).poll_shutdown(cx))?;
                open.send = None;
            }
            Poll::Ready(Ok(()))
        })
    }
}

#[cfg(test)]
pub(super) mod test_support {
    use super::AltsStream;

    pub(crate) fn server<S>(io: S, key: &[u8]) -> AltsStream<S> {
        let mut stream = AltsStream::client(io, key, 4096, &[]).unwrap();
        let state = stream.0.as_mut().unwrap();
        std::mem::swap(&mut state.send, &mut state.recv);
        stream
    }
}

#[cfg(test)]
mod tests {
    use super::{AltsStream, ErrorKind, MAX_SEND, OVERHEAD, test_support::server};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex, empty};

    const KEY: [u8; 44] = {
        let mut key = [0; 44];
        let mut i = 0;
        while i < 44 {
            key[i] = i as u8;
            i += 1;
        }
        key
    };

    #[test]
    fn grpc_go_rekey_nist_vectors() {
        // grpc-go f3c26c55 credentials/alts/internal/conn/aeadrekey_test.go
        let key = hex::decode("0000000000000000000000000000000001010101010101010101010101010101020202020202020202020202").unwrap();
        for (size, expected) in [
            (0, "85e873e002f6ebdc4060954eb8675508"),
            (
                16,
                "51e9a8cb23ca2512c8256afff8e72d681aca19a1148ac115e83df4888cc00d11",
            ),
        ] {
            let mut state = AltsStream::client((), &key, 0, &[]).unwrap().0.unwrap();
            state.seal(&vec![0; size]).unwrap();
            assert_eq!(hex::encode(&state.pending[8..]), expected);
        }
    }

    #[test]
    fn go_frames_both_directions_across_rekey_and_exhaustion() {
        // Go crypto/aes + cipher.NewGCM, key 00..2b, plaintext "alts"
        for (start, vectors) in [
            (
                0,
                &[(
                    "18000000060000003ef0a9325b96b4b8edd37be1ab516cbde98a7915",
                    "1800000006000000d7a860a38724e89c4fa5a4a4aa512d2b26ec901d",
                )][..],
            ),
            (
                65535,
                &[
                    (
                        "180000000600000083dd6044b711702f327291608b8fd3578e6a3f4a",
                        "180000000600000048fba9012b5a8f0e624754a718ea7be876f1f86e",
                    ),
                    (
                        "1800000006000000dc829bf5097e8b157c952316b5fe6da9ad8acf60",
                        "18000000060000000e3c9b5447972fa438b6e4b4e99a6c95edf3720f",
                    ),
                ][..],
            ),
            (
                u64::MAX,
                &[(
                    "18000000060000001dfcb4a93b1abf1c30f0a1940244c6289e3777d0",
                    "1800000006000000f31e5e720186f1abc09627cb95d3cdc14ffe4096",
                )][..],
            ),
        ] {
            let mut client = AltsStream::client((), &KEY, 0, &[]).unwrap().0.unwrap();
            let mut server = server((), &KEY).0.unwrap();
            for state in [&mut client, &mut server] {
                state.send.as_mut().unwrap().counter = Some(start);
                state.recv.as_mut().unwrap().counter = Some(start);
            }
            for (out, back) in vectors {
                client.seal(b"alts").unwrap();
                server.seal(b"alts").unwrap();
                assert_eq!(hex::encode(&client.pending), *out);
                assert_eq!(hex::encode(&server.pending), *back);
                client.incoming = server.pending.split();
                server.incoming = client.pending.split();
                for state in [&mut client, &mut server] {
                    assert!(state.open_record().unwrap());
                    assert_eq!(&state.verified[..], b"alts");
                }
            }
            if start == u64::MAX {
                assert!(client.seal(b"again").is_err());
                server.incoming = hex::decode(vectors[0].0).unwrap().as_slice().into();
                assert!(server.open_record().is_err());
            }
        }
    }

    #[tokio::test]
    async fn bad_records_poison_both_halves_without_releasing_data() {
        let mut data = server((), &KEY).0.unwrap();
        data.seal(b"secret").unwrap();
        let good = data.pending.to_vec();
        let mut corrupt = good.clone();
        *corrupt.last_mut().unwrap() ^= 1;
        let mut wrong = good.clone();
        wrong[4] = 7;
        let mut reflected = AltsStream::client((), &KEY, 0, &[]).unwrap().0.unwrap();
        reflected.seal(b"secret").unwrap();
        for input in [
            corrupt,
            wrong,
            reflected.pending.to_vec(),
            good[..3].to_vec(),
            good[..good.len() - 1].to_vec(),
            19u32.to_le_bytes().to_vec(),
            1_048_577u32.to_le_bytes().to_vec(),
        ] {
            let mut stream = AltsStream::client(empty(), &KEY, 0, &input).unwrap();
            let mut dst = [42; 64];
            assert!(stream.read(&mut dst).await.is_err());
            assert_eq!(dst, [42; 64]);
            assert!(stream.0.is_none());
            assert_eq!(
                stream.shutdown().await.unwrap_err().kind(),
                ErrorKind::BrokenPipe
            );
            assert_eq!(
                stream.write(b"no").await.unwrap_err().kind(),
                ErrorKind::BrokenPipe
            );
        }
        let mut stream = AltsStream::client(empty(), &KEY, 0, &[]).unwrap();
        stream.0.as_mut().unwrap().send.as_mut().unwrap().counter = None;
        assert!(stream.write(b"no").await.is_err());
        assert!(stream.0.is_none());
    }

    #[tokio::test]
    async fn empty_coalesced_records_and_split_headers() {
        let mut state = server((), &KEY).0.unwrap();
        for msg in [b"".as_slice(), b"abc", b"def"] {
            state.seal(msg).unwrap();
            state.pending[6] = 0xab;
            state.incoming.extend_from_slice(&state.pending.split());
        }
        for split in [1, 4, 7, 10, state.incoming.len()] {
            let (first, rest) = state.incoming.split_at(split);
            let mut stream = AltsStream::client(rest, &KEY, 0, first).unwrap();
            let mut dst = [0; 6];
            for part in dst.chunks_mut(2) {
                stream.read_exact(part).await.unwrap();
            }
            assert_eq!(&dst, b"abcdef");
            assert_eq!(stream.read(&mut dst).await.unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn shutdown_preserves_buffered_and_future_peer_records() {
        let (io, peer) = duplex(128);
        let mut client = AltsStream::client(io, &KEY, 0, &[]).unwrap();
        let mut remote = server(peer, &KEY);
        remote.write_all(b"first").await.unwrap();
        assert_eq!(client.read_u8().await.unwrap(), b'f');
        client.shutdown().await.unwrap();
        client.shutdown().await.unwrap();
        assert_eq!(
            client.write(b"x").await.unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        let mut reply = [0; 4];
        client.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"irst");
        assert_eq!(remote.read(&mut reply).await.unwrap(), 0);
        remote.write_all(b"final").await.unwrap();
        remote.shutdown().await.unwrap();
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest, b"final");
    }

    #[tokio::test]
    async fn one_byte_writes_preserve_sealed_records_and_shutdown_drains() {
        let (io, mut peer) = duplex(1);
        let mut stream = AltsStream::client(io, &KEY, 0, &[]).unwrap();
        let sender = async {
            stream.write_all(b"alts").await.unwrap();
            stream.flush().await.unwrap();
            stream.write_all(b"two").await.unwrap();
            stream.shutdown().await.unwrap();
            assert_eq!(
                stream.write(b"x").await.unwrap_err().kind(),
                ErrorKind::BrokenPipe
            );
        };
        let mut wire = Vec::new();
        let (_, received) = tokio::join!(sender, peer.read_to_end(&mut wire));
        assert_eq!(received.unwrap(), 2 * OVERHEAD + 7);
        assert_eq!(
            hex::encode(&wire[..28]),
            "18000000060000003ef0a9325b96b4b8edd37be1ab516cbde98a7915"
        );
        let mut received = Vec::new();
        server(&wire[..], &KEY)
            .read_to_end(&mut received)
            .await
            .unwrap();
        assert_eq!(received, b"altstwo");
    }

    #[tokio::test]
    async fn negotiated_send_limit_includes_the_header_and_tag() {
        assert!(AltsStream::client(empty(), &KEY, 4095, &[]).is_err());
        for (cap, limit) in [
            (0, MAX_SEND),
            (4096, 4096),
            (8192, 8192),
            (1 << 20, MAX_SEND),
        ] {
            let mut stream = AltsStream::client(empty(), &KEY, cap, &[]).unwrap();
            assert_eq!(
                stream.write(&vec![1; MAX_SEND]).await.unwrap(),
                limit - OVERHEAD
            );
        }
    }

    #[tokio::test]
    async fn large_stream_round_trips_directly_through_incoming_spare_capacity() {
        let payload: Vec<u8> = (0..(256 << 10) + 17).map(|i| (i % 251) as u8).collect();
        let (io, peer) = duplex(192 << 10);
        let mut client = AltsStream::client(io, &KEY, 0, &[]).unwrap();
        let mut remote = server(peer, &KEY);
        let expected = payload.clone();
        let writer = tokio::spawn(async move {
            remote.write_all(&expected).await.unwrap();
            remote.shutdown().await.unwrap();
        });
        let mut received = Vec::new();
        client.read_to_end(&mut received).await.unwrap();
        writer.await.unwrap();
        assert_eq!(received, payload);
    }
}
