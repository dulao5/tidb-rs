//! A client socket that can change the runtime that watches it (no Go counterpart: Go has one
//! netpoller for all goroutines).
//!
//! A tokio socket stays with the runtime on which it was made, and that runtime's thread wakes
//! the connection for each command. When a connection moves to another thread
//! ([`tidb_runtime::place`]), its socket has to follow, or every command would still start with a
//! wake-up on the old thread.
//!
//! The halves are below TLS and the PROXY protocol, which do not notice: the read half registers
//! a duplicate of the descriptor with the new runtime at its next read and leaves the new write
//! half for the next write.

use std::io;
use std::io::IoSlice;
use std::os::fd::AsFd;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpStream, UnixStream, tcp, unix};
use tokio::runtime::Handle;

/// A stream socket of tokio that splits into owned halves.
pub(crate) trait Socket: Sized + Send + 'static {
    type Read: AsyncRead + Send + Unpin;
    type Write: AsyncWrite + Send + Unpin;
    // glue: tokio's into_split
    fn split(self) -> (Self::Read, Self::Write);
    /// The same socket, watched by the current runtime.
    // glue: dup(2) and register
    fn again(read: &Self::Read) -> io::Result<Self>;
    /// Drops the half without shutting the socket down.
    // glue: tokio's forget
    fn forget(write: Self::Write);
}

impl Socket for TcpStream {
    type Read = tcp::OwnedReadHalf;
    type Write = tcp::OwnedWriteHalf;
    // glue: tokio's into_split
    fn split(self) -> (Self::Read, Self::Write) {
        self.into_split()
    }
    // glue: dup(2) and register
    fn again(read: &Self::Read) -> io::Result<Self> {
        let fd = read.as_ref().as_fd().try_clone_to_owned()?;
        TcpStream::from_std(fd.into())
    }
    // glue: tokio's forget
    fn forget(write: Self::Write) {
        write.forget();
    }
}

impl Socket for UnixStream {
    type Read = unix::OwnedReadHalf;
    type Write = unix::OwnedWriteHalf;
    // glue: tokio's into_split
    fn split(self) -> (Self::Read, Self::Write) {
        self.into_split()
    }
    // glue: dup(2) and register
    fn again(read: &Self::Read) -> io::Result<Self> {
        let fd = read.as_ref().as_fd().try_clone_to_owned()?;
        UnixStream::from_std(fd.into())
    }
    // glue: tokio's forget
    fn forget(write: Self::Write) {
        write.forget();
    }
}

/// A value for one of the halves. The flag saves the lock on the way of every read and write.
struct Slot<T> {
    full: AtomicBool,
    value: Mutex<Option<T>>,
}

impl<T> Slot<T> {
    // glue: constructor
    fn new() -> Slot<T> {
        Slot {
            full: AtomicBool::new(false),
            value: Mutex::new(None),
        }
    }
    // glue: accessor
    fn put(&self, v: T) {
        *self.value.lock() = Some(v);
        self.full.store(true, Ordering::Release);
    }
    // glue: accessor
    fn take(&self) -> Option<T> {
        if !self.full.load(Ordering::Acquire) {
            return None;
        }
        self.full.store(false, Ordering::Relaxed);
        self.value.lock().take()
    }
}

/// Tells the socket of a connection to move.
#[derive(Clone)]
pub(crate) struct SocketMover(Arc<Slot<Handle>>);

impl SocketMover {
    /// The next read registers the socket with `runtime`.
    // glue: connection placement
    pub(crate) fn move_to(&self, runtime: Handle) {
        self.0.put(runtime);
    }
}

pub(crate) struct ReadHalf<S: Socket> {
    half: S::Read,
    target: Arc<Slot<Handle>>,
    write: Arc<Slot<S::Write>>,
}

pub(crate) struct WriteHalf<S: Socket> {
    /// `None` only while it is replaced.
    half: Option<S::Write>,
    next: Arc<Slot<S::Write>>,
}

/// Splits `socket` into halves that can move.
// glue: connection placement
pub(crate) fn split<S: Socket>(socket: S) -> (ReadHalf<S>, WriteHalf<S>, SocketMover) {
    let (r, w) = socket.split();
    let target = Arc::new(Slot::new());
    let write = Arc::new(Slot::new());
    (
        ReadHalf {
            half: r,
            target: Arc::clone(&target),
            write: Arc::clone(&write),
        },
        WriteHalf {
            half: Some(w),
            next: write,
        },
        SocketMover(target),
    )
}

impl<S: Socket> ReadHalf<S> {
    // glue: connection placement
    fn follow(&mut self) {
        let Some(runtime) = self.target.take() else {
            return;
        };
        let _entered = runtime.enter();
        // Without a descriptor to spare the socket stays where it is, which only costs time.
        if let Ok(socket) = S::again(&self.half) {
            let (r, w) = socket.split();
            self.half = r;
            // A write half that was never used must not shut the socket down either.
            if let Some(unused) = self.write.take() {
                S::forget(unused);
            }
            self.write.put(w);
        }
    }
}

impl<S: Socket> Drop for ReadHalf<S> {
    // glue: connection placement
    fn drop(&mut self) {
        if let Some(unused) = self.write.take() {
            S::forget(unused);
        }
    }
}

impl<S: Socket> AsyncRead for ReadHalf<S> {
    // glue: connection placement
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.follow();
        Pin::new(&mut self.half).poll_read(cx, buf)
    }
}

impl<S: Socket> WriteHalf<S> {
    // glue: connection placement
    fn half(&mut self) -> io::Result<Pin<&mut S::Write>> {
        if let Some(next) = self.next.take()
            && let Some(old) = self.half.replace(next)
        {
            S::forget(old);
        }
        match &mut self.half {
            Some(w) => Ok(Pin::new(w)),
            None => Err(io::ErrorKind::NotConnected.into()),
        }
    }
}

impl<S: Socket> AsyncWrite for WriteHalf<S> {
    // glue: connection placement
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.half()?.poll_write(cx, buf)
    }
    // glue: connection placement
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.half()?.poll_write_vectored(cx, bufs)
    }
    // glue: connection placement
    fn is_write_vectored(&self) -> bool {
        self.half.as_ref().is_some_and(|w| w.is_write_vectored())
    }
    // glue: connection placement
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.half()?.poll_flush(cx)
    }
    // glue: connection placement
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.half()?.poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    }

    async fn round_trip<A, R, W>(peer: &mut A, r: &mut R, w: &mut W, i: u8)
    where
        A: AsyncRead + AsyncWrite + Unpin,
        R: AsyncRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        let mut b = [0; 3];
        // The read waits first, so that the new registration has to wake it.
        let (n, _) = tokio::join!(r.read_exact(&mut b), async {
            tokio::time::sleep(Duration::from_millis(2)).await;
            peer.write_all(&[i; 3]).await.unwrap();
        });
        n.unwrap();
        assert_eq!(b, [i; 3]);
        w.write_all(&[i + 100; 3]).await.unwrap();
        peer.read_exact(&mut b).await.unwrap();
        assert_eq!(b, [i + 100; 3]);
    }

    /// The first runtime is shut down in the end: a socket that it still watched would fail.
    fn moves<S: Socket, A>(pair: impl AsyncFnOnce() -> (A, S))
    where
        A: AsyncRead + AsyncWrite + Unpin,
    {
        let (first, second, client) = (runtime(), runtime(), runtime());
        let (mut peer, mut r, mut w, mover) = first.block_on(async {
            let (peer, socket) = pair().await;
            let (r, w, mover) = split(socket);
            (peer, r, w, mover)
        });
        // The peer was made on the first runtime too, so both stay there until the last round.
        first.block_on(round_trip(&mut peer, &mut r, &mut w, 1));
        for (i, rt) in [&second, &first, &second].into_iter().enumerate() {
            mover.move_to(rt.handle().clone());
            client.block_on(round_trip(&mut peer, &mut r, &mut w, 2 + i as u8));
        }
        // Moved, and closed before anything was written: the peer must see the end only now.
        mover.move_to(second.handle().clone());
        client.block_on(async {
            peer.write_all(&[9]).await.unwrap();
            assert_eq!(r.read_u8().await.unwrap(), 9);
            let mut b = [0; 1];
            let early = tokio::time::timeout(Duration::from_millis(20), peer.read(&mut b)).await;
            assert!(early.is_err(), "the socket was shut down by the move");
            drop(w);
            assert_eq!(peer.read(&mut b).await.unwrap(), 0);
            drop(r);
        });
    }

    #[test]
    fn a_tcp_socket_moves_between_runtimes() {
        moves(async || {
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let peer = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
            (peer, l.accept().await.unwrap().0)
        });
    }

    #[test]
    fn a_unix_socket_moves_between_runtimes() {
        moves(async || UnixStream::pair().unwrap());
    }

    /// Only the runtime the socket was moved to can wake the reader.
    #[test]
    fn a_moved_socket_does_not_need_its_first_runtime() {
        let (first, second, client) = (runtime(), runtime(), runtime());
        let l = client.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
        let addr = l.local_addr().unwrap();
        let socket = first.block_on(TcpStream::connect(addr)).unwrap();
        let (mut r, mut w, mover) = split(socket);
        let (mut peer, _) = client.block_on(l.accept()).unwrap();
        mover.move_to(second.handle().clone());
        client.block_on(round_trip(&mut peer, &mut r, &mut w, 1));
        drop(first);
        client.block_on(round_trip(&mut peer, &mut r, &mut w, 2));
    }
}
