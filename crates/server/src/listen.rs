//! The accept loop. A connection has a short time to send its request head
//! and there is a fixed number of them, so clients without a token cannot
//! use up the file descriptors the store needs. Shutdown waits for requests
//! in progress, up to a deadline that no stalled client can extend.
use super::*;
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    server::graceful::GracefulShutdown,
    service::TowerToHyperService,
};
use std::{
    io::{self, ErrorKind},
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpListener,
    task::JoinSet,
    time,
};

// Every live stream and 256 more for requests, below the 1024 descriptors
// that a process gets by default.
const CONNECTIONS: usize = STREAMS + 256;
// Also closes a kept-alive connection that sends no further request. Longer
// than the 60 seconds after which proxies drop one, so that they do it first
// and never send a request into a connection that is being closed.
const HEAD_WAIT: Duration = Duration::from_secs(75);
const DRAIN: Duration = Duration::from_secs(30);
const WRITE_WAIT: Duration = Duration::from_secs(30);

// A client can stop reading after the service has already returned a
// response. Only a blocked socket starts the timer, so idle live streams
// and long computations do not pay for a timer or consume their deadline.
struct Socket<T> {
    io: T,
    stalled: Option<Pin<Box<time::Sleep>>>,
}
impl<T> Socket<T> {
    fn new(io: T) -> Self {
        Self { io, stalled: None }
    }

    fn progress(
        &mut self,
        cx: &mut Context<'_>,
        result: Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        if result.is_ready() {
            self.stalled = None;
            return result;
        }
        let timer = self
            .stalled
            .get_or_insert_with(|| Box::pin(time::sleep(WRITE_WAIT)));
        timer
            .as_mut()
            .poll(cx)
            .map(|()| Err(ErrorKind::TimedOut.into()))
    }
}
impl<T: AsyncRead + Unpin> AsyncRead for Socket<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}
impl<T: AsyncWrite + Unpin> AsyncWrite for Socket<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.io).poll_write(cx, buf);
        self.progress(cx, result)
    }
    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.io).poll_write_vectored(cx, buf);
        self.progress(cx, result)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

pub async fn serve(listener: TcpListener, app: Router, stop: impl Future<Output = ()>) {
    let mut http = http1::Builder::new();
    // Keep the original response buffers and their byte permits until sent.
    http.timer(TokioTimer::new())
        .header_read_timeout(HEAD_WAIT)
        .writev(true);
    let slots = Arc::new(Semaphore::new(CONNECTIONS));
    let graceful = GracefulShutdown::new();
    let mut connections = JoinSet::new();
    let mut stop = std::pin::pin!(stop);
    loop {
        // Further clients wait in the listen queue until a slot is free.
        let accept = async {
            let slot = slots.clone().acquire_owned().await;
            (slot, listener.accept().await)
        };
        let (slot, stream) = tokio::select! {
            _ = &mut stop => break,
            Some(_) = connections.join_next() => continue,
            (slot, accepted) = accept => match accepted {
                Ok((stream, _)) => (slot, stream),
                Err(e) => {
                    // A client that left needs no pause. Running out of
                    // descriptors does, until some connections close.
                    if !matches!(e.kind(), ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset) {
                        log!("cannot accept connections, retrying: {e}");
                        time::sleep(Duration::from_secs(1)).await;
                    }
                    continue;
                }
            },
        };
        // Live events are small and must not wait for an acknowledgment.
        let _ = stream.set_nodelay(true);
        let service = TowerToHyperService::new(app.clone());
        let connection =
            graceful.watch(http.serve_connection(TokioIo::new(Socket::new(stream)), service));
        connections.spawn(async move {
            let _slot = slot;
            // An error here is the client's: it left or sent no valid request.
            let _ = connection.await;
        });
    }
    drop(listener);
    if time::timeout(DRAIN, graceful.shutdown()).await.is_err() {
        log!("closing connections that did not finish in {DRAIN:?}");
    }
    connections.shutdown().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    #[tokio::test(start_paused = true)]
    async fn write_deadline_resets_on_progress_and_ignores_idle_time() -> Result<()> {
        let (tx, mut rx) = tokio::io::duplex(1);
        let mut tx = Socket::new(tx);
        time::sleep(WRITE_WAIT * 2).await;
        tx.write_all(b"a").await?;
        let start = time::Instant::now();
        let unblock = async {
            time::sleep(WRITE_WAIT / 2).await;
            rx.read_u8().await
        };
        let (wrote, first) = tokio::join!(tx.write_all(b"b"), unblock);
        assert_eq!(first?, b'a');
        wrote?;
        let err = tx
            .write_vectored(&[io::IoSlice::new(b"c")])
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert_eq!(start.elapsed(), WRITE_WAIT + WRITE_WAIT / 2);
        Ok(())
    }

    // The paused clock moves on as soon as every task waits for a timer.
    #[tokio::test(start_paused = true)]
    async fn stalled_clients_are_closed_and_cannot_hold_up_shutdown() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let app = Router::new().route("/stuck", get(std::future::pending::<()>));
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(serve(listener, app, async {
            let _ = stopped.await;
        }));
        let start = time::Instant::now();
        let mut partial = TcpStream::connect(address).await?;
        partial.write_all(b"GET /stuck HTTP/1.1\r\n").await?;
        partial.read_to_end(&mut Vec::new()).await?;
        assert!((HEAD_WAIT..HEAD_WAIT * 2).contains(&start.elapsed()));

        let mut stuck = TcpStream::connect(address).await?;
        stuck
            .write_all(b"GET /stuck HTTP/1.1\r\nHost: test\r\n\r\n")
            .await?;
        time::sleep(HEAD_WAIT * 2).await; // a request being answered has no such limit
        assert!(!server.is_finished());
        let start = time::Instant::now();
        stop.send(()).unwrap();
        server.await?;
        assert!((DRAIN..DRAIN * 2).contains(&start.elapsed()));
        assert_eq!(stuck.read_to_end(&mut Vec::new()).await?, 0);
        Ok(())
    }
}
