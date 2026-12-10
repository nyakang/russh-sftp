pub mod error;
pub mod fs;
mod handler;
pub mod rawsession;
pub(crate) mod runtime;
mod session;

pub use handler::Handler;
pub use rawsession::RawSftpSession;
#[cfg(feature = "raw-string")]
pub use session::LimitedReadDir;
pub use session::{DirectoryReader, SftpSession};

use bytes::Bytes;
use std::sync::Arc;
use tokio::{
    io::{self, AsyncRead, AsyncWrite, AsyncWriteExt},
    select,
    sync::mpsc,
};
use tokio_util::sync::CancellationToken;

use crate::{error::Error as StreamError, protocol::Packet, utils::read_packet};

macro_rules! into_wrap {
    ($handler:expr) => {
        match $handler.await {
            Err(error) => Err(error.into()),
            Ok(()) => Ok(()),
        }
    };
}

#[derive(Clone, Debug)]
pub struct Config {
    /// Maximum size of a single packet in bytes. Default: 256 KiB.
    pub max_packet_len: u32,
    /// Maximum number of concurrent in-flight read requests. Default: 16.
    pub max_concurrent_reads: usize,
    /// Maximum number of concurrent in-flight write requests. Default: 16.
    pub max_concurrent_writes: usize,
    /// Preferred maximum size of a framed write packet. Default: 32 KiB.
    pub max_write_packet_len: u32,
    /// Timeout in seconds for a reply to each request,
    /// counted once the request is written to the stream. Default: 10.
    pub request_timeout_secs: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_packet_len: 262144,
            max_concurrent_reads: 16,
            max_concurrent_writes: 16,
            max_write_packet_len: 32768,
            request_timeout_secs: 10,
        }
    }
}

async fn execute_handler<H>(bytes: &mut Bytes, handler: &mut H) -> Result<(), error::Error>
where
    H: Handler + Send,
{
    match Packet::try_from(bytes)? {
        Packet::Version(p) => into_wrap!(handler.version(p)),
        Packet::Status(p) => into_wrap!(handler.status(p)),
        Packet::Handle(p) => into_wrap!(handler.handle(p)),
        Packet::Data(p) => into_wrap!(handler.data(p)),
        Packet::Name(p) => into_wrap!(handler.name(p)),
        Packet::Attrs(p) => into_wrap!(handler.attrs(p)),
        Packet::ExtendedReply(p) => into_wrap!(handler.extended_reply(p)),
        _ => Err(error::Error::UnexpectedBehavior(
            "A packet was received that could not be processed.".to_owned(),
        )),
    }
}

async fn process_handler<S, H>(
    stream: &mut S,
    handler: &mut H,
    cfg: &Config,
) -> Result<(), StreamError>
where
    S: AsyncRead + Unpin,
    H: Handler + Send,
{
    let mut bytes = read_packet(stream, cfg.max_packet_len).await?;
    Ok(execute_handler(&mut bytes, handler).await?)
}

/// Run processing stream as SFTP client. Is a simple handler of incoming
/// and outgoing packets. Can be used for non-standard implementations
pub fn run<S, H>(
    stream: S,
    handler: H,
    fail_pending: Arc<dyn Fn(error::Error) + Send + Sync + 'static>,
) -> mpsc::UnboundedSender<Bytes>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: Handler + Send + 'static,
{
    run_with_config(stream, handler, Config::default(), fail_pending)
}

/// Run processing stream as SFTP client with custom configuration
pub fn run_with_config<S, H>(
    stream: S,
    handler: H,
    cfg: Config,
    fail_pending: Arc<dyn Fn(error::Error) + Send + Sync + 'static>,
) -> mpsc::UnboundedSender<Bytes>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: Handler + Send + 'static,
{
    run_outgoing(stream, handler, cfg, fail_pending)
}

/// Packet of the write half that is told once it is written to the stream
pub(crate) trait Outgoing: Send + 'static {
    fn bytes(&self) -> &Bytes;
    fn written(self);
}

impl Outgoing for Bytes {
    fn bytes(&self) -> &Bytes {
        self
    }

    fn written(self) {}
}

/// Same as [`run_with_config`], but with packets that know when they are written
pub(crate) fn run_outgoing<S, H, T>(
    stream: S,
    mut handler: H,
    cfg: Config,
    fail_pending: Arc<dyn Fn(error::Error) + Send + Sync + 'static>,
) -> mpsc::UnboundedSender<T>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    H: Handler + Send + 'static,
    T: Outgoing,
{
    let (tx, mut rx) = mpsc::unbounded_channel::<T>();
    let (mut rd, mut wr) = io::split(stream);

    let rc = CancellationToken::new();
    let wc = rc.clone();
    {
        let fail_pending = fail_pending.clone();
        runtime::spawn(async move {
            loop {
                select! {
                    result = process_handler(&mut rd, &mut handler, &cfg) => {
                        match result {
                            Err(StreamError::UnexpectedEof) => {
                                fail_pending(error::Error::UnexpectedBehavior(
                                    "SFTP stream closed".to_owned(),
                                ));
                                break;
                            }
                            Err(err) => {
                                warn!("{}", err);
                                fail_pending(error::Error::UnexpectedBehavior(format!(
                                    "SFTP stream failed: {err}",
                                )));
                                break;
                            }
                            Ok(_) => (),
                        }
                    },
                    _ = rc.cancelled() => break,
                }
            }

            rc.cancel();
            debug!("read half of sftp stream ended");
        });
    }

    runtime::spawn(async move {
        loop {
            select! {
                data = rx.recv() => {
                    let Some(data) = data else { break; };
                    if data.bytes().is_empty() {
                        let _ = wr.shutdown().await;
                        break;
                    }

                    if let Err(error) = wr.write_all(data.bytes()).await {
                        warn!("{}", error);
                        fail_pending(error::Error::from(error));
                        wc.cancel();
                        break;
                    }

                    data.written();
                },
                _ = wc.cancelled() => break,
            }
        }

        wc.cancel();
        debug!("write half of sftp stream ended");
    });

    tx
}
