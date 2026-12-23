//! Gives up on a signed-in connection that has gone silent, however long a
//! download takes that keeps moving.

use std::{
    fmt, io,
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};

use async_imap::extensions::idle::Handle;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::{Sleep, sleep},
};

use crate::{commands::Transport, limits::in_seconds};

/// A stream that fails with [`Silence`] when a read, write, flush or shutdown
/// has waited for `limit` without anything getting through.
///
/// Whatever happens between those calls doesn't count, such as saving a message
/// to a slow disk. The clock starts when a call has to wait, and stops when one
/// gets anywhere. They must all come from one task, as a session's do.
///
/// It goes around the TLS stream, not inside it. TLS can return data while its
/// own read is still waiting, so a clock inside would go on while that data is
/// being saved. The price is that only whole TLS records count, which hold up
/// to 16 KB. So a connection slower than about 270 bytes a second can be cut
/// off.
#[derive(Debug)]
pub(crate) struct SilenceLimit<T> {
    stream: T,
    /// Its name and port, for the error.
    server: String,
    limit: Duration,
    clock: Clock,
}

#[derive(Debug)]
enum Clock {
    /// Silence is fine. Only [`Parked`] sets this.
    Off,
    /// Nothing is waiting.
    Stopped,
    Running(Pin<Box<Sleep>>),
}

impl<T> SilenceLimit<T> {
    pub(crate) fn new(stream: T, server: String, limit: Duration) -> Self {
        Self {
            stream,
            server,
            limit,
            clock: Clock::Stopped,
        }
    }

    /// Passes on the result of a call to the stream, unless it has waited too
    /// long.
    fn limited<R>(&mut self, cx: &mut Context<'_>, result: Poll<io::Result<R>>) -> Poll<io::Result<R>> {
        if result.is_ready() {
            if matches!(self.clock, Clock::Running(_)) {
                self.clock = Clock::Stopped;
            }
            return result;
        }
        if matches!(self.clock, Clock::Stopped) {
            self.clock = Clock::Running(Box::pin(sleep(self.limit)));
        }
        let Clock::Running(end) = &mut self.clock else {
            return Poll::Pending;
        };
        ready!(end.as_mut().poll(cx));
        self.clock = Clock::Stopped;
        let (server, limit) = (self.server.clone(), self.limit);
        Poll::Ready(Err(io::Error::new(io::ErrorKind::TimedOut, Silence { server, limit })))
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for SilenceLimit<T> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_read(cx, buf);
        self.limited(cx, result)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for SilenceLimit<T> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.limited(cx, result)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_flush(cx);
        self.limited(cx, result)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_shutdown(cx);
        self.limited(cx, result)
    }
}

/// The error of a [`SilenceLimit`], inside an [`io::Error`]. The system has
/// timeouts of its own, so the kind alone doesn't tell them apart.
#[derive(Debug)]
pub(crate) struct Silence {
    server: String,
    limit: Duration,
}

impl Silence {
    pub(crate) fn find(error: &io::Error) -> Option<&Self> {
        error.get_ref()?.downcast_ref()
    }
}

impl fmt::Display for Silence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} sent nothing for {}", self.server, in_seconds(self.limit))
    }
}

impl std::error::Error for Silence {}

/// A connection parked in IDLE, where silence is normal. The clock is off for
/// as long as this exists, however that ends, and `DONE` can't be sent before.
pub(crate) struct Parked<'a, T: Transport>(&'a mut Handle<SilenceLimit<T>>);

impl<'a, T: Transport> Parked<'a, T> {
    /// Call once the server has agreed to IDLE.
    pub(crate) fn new(idle: &'a mut Handle<SilenceLimit<T>>) -> Self {
        idle.as_mut().clock = Clock::Off;
        Self(idle)
    }

    pub(crate) fn idle(&mut self) -> &mut Handle<SilenceLimit<T>> {
        self.0
    }
}

impl<T: Transport> Drop for Parked<'_, T> {
    fn drop(&mut self) {
        self.0.as_mut().clock = Clock::Stopped;
    }
}

#[cfg(test)]
mod tests {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt, BufStream, DuplexStream, duplex},
        time::Instant,
    };

    use super::*;
    use crate::test_server::{Reply, TestServer, in_paused_time};

    const LIMIT: Duration = Duration::from_secs(60);

    fn limited<T>(stream: T) -> SilenceLimit<T> {
        SilenceLimit::new(stream, "mail.example.com:993".into(), LIMIT)
    }

    /// `call` waits for exactly the limit, and says why it failed.
    async fn assert_times_out<R: fmt::Debug>(call: impl Future<Output = io::Result<R>>) {
        let started = Instant::now();
        let error = call.await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(Silence::find(&error).unwrap().to_string(), "mail.example.com:993 sent nothing for 60 seconds");
        assert_eq!(started.elapsed().as_secs(), 60);
    }

    #[tokio::test(start_paused = true)]
    async fn every_kind_of_call_times_out() {
        in_paused_time(async {
            let (client, _server) = duplex(8);
            let mut stream = limited(client);
            assert_times_out(stream.read_u8()).await;
            // The first 8 bytes get through.
            assert_times_out(stream.write_all(&[0; 9])).await;

            // Takes everything, and passes it on when told to.
            let buffered = || {
                let (client, server) = duplex(8);
                (limited(BufStream::new(client)), server)
            };
            let (mut stream, _server) = buffered();
            stream.write_all(&[0; 9]).await.unwrap();
            assert_times_out(stream.flush()).await;
            let (mut stream, _server) = buffered();
            stream.write_all(&[0; 9]).await.unwrap();
            assert_times_out(stream.shutdown()).await;
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_byte_every_50_seconds_is_enough() {
        in_paused_time(async {
            let (client, mut server) = duplex(1);
            let mut stream = limited(client);
            let started = Instant::now();
            let send = async {
                for byte in 0..20 {
                    tokio::time::sleep(Duration::from_secs(50)).await;
                    server.write_u8(byte).await.unwrap();
                }
            };
            let mut received = [0; 20];
            let (read, ()) = tokio::join!(stream.read_exact(&mut received), send);
            read.unwrap();
            assert_eq!(received.to_vec(), (0..20).collect::<Vec<u8>>());
            assert_eq!(started.elapsed().as_secs(), 20 * 50);

            // The same for sending.
            let receive = async {
                for _ in 0..20 {
                    tokio::time::sleep(Duration::from_secs(50)).await;
                    server.read_u8().await.unwrap();
                }
            };
            let (written, ()) = tokio::join!(stream.write_all(&received), receive);
            written.unwrap();
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn time_between_calls_does_not_count() {
        in_paused_time(async {
            let (client, mut server) = duplex(8);
            let mut stream = limited(client);
            server.write_u8(1).await.unwrap();
            stream.read_u8().await.unwrap();

            tokio::time::sleep(LIMIT * 10).await;

            let send = async {
                tokio::time::sleep(Duration::from_secs(59)).await;
                server.write_u8(2).await.unwrap();
            };
            let (read, ()) = tokio::join!(stream.read_u8(), send);
            assert_eq!(read.unwrap(), 2);
            assert_times_out(stream.read_u8()).await;
        })
        .await;
    }

    /// A read that was given up, and then something is sent.
    #[tokio::test(start_paused = true)]
    async fn sending_restarts_the_clock_for_reading() {
        in_paused_time(async {
            let (client, _server) = duplex(8);
            let mut stream = limited(client);
            tokio::time::timeout(LIMIT / 2, stream.read_u8()).await.unwrap_err();
            stream.write_u8(1).await.unwrap();
            assert_times_out(stream.read_u8()).await;
        })
        .await;
    }

    #[test]
    fn a_timeout_of_the_system_is_not_silence() {
        assert!(Silence::find(&io::ErrorKind::TimedOut.into()).is_none());
        assert!(Silence::find(&io::Error::new(io::ErrorKind::TimedOut, "timed out")).is_none());
    }

    // --- IDLE ---

    /// A connection on which IDLE has just begun. The server sends `news`, and
    /// doesn't answer `DONE`.
    async fn idling(news: &'static str) -> Handle<SilenceLimit<DuplexStream>> {
        let server = TestServer::new([]);
        server.script(move |_, _| Some(Reply::stall(news)));
        let mut idle = server.connect().await.unwrap().idle();
        idle.init().await.unwrap();
        idle
    }

    /// However it ends: with news, because nobody waits any longer, or before
    /// anybody did.
    #[tokio::test(start_paused = true)]
    async fn the_clock_is_off_only_while_parked() {
        const DAY: Duration = Duration::from_hours(24);
        in_paused_time(async {
            for (news, wait) in [("+ idling\r\n", Some(DAY)), ("+ idling\r\n* 6 EXISTS\r\n", Some(DAY)), ("+ idling\r\n", None)] {
                let mut idle = idling(news).await;
                {
                    let mut parked = Parked::new(&mut idle);
                    if let Some(wait) = wait {
                        let (news_arrived, _stop) = parked.idle().wait_with_timeout(DAY * 2);
                        let started = Instant::now();
                        let ended = tokio::time::timeout(wait, news_arrived).await;
                        assert_eq!(ended.is_ok(), news.contains("EXISTS"));
                        assert_eq!(started.elapsed(), if ended.is_ok() { Duration::ZERO } else { DAY });
                    }
                }

                let done = async {
                    match idle.done().await {
                        Err(async_imap::error::Error::Io(e)) => Err(e),
                        other => Ok(other),
                    }
                };
                assert_times_out(done).await;
            }
        })
        .await;
    }
}
