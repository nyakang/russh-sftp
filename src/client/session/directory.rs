//! Incremental directory reads with a bounded request window and owned cleanup.
use std::sync::Arc;

use futures::{future::BoxFuture, stream::FuturesOrdered, StreamExt};

use super::SftpSession;
use crate::client::{error::Error, fs::ReadDir, rawsession::SftpResult, runtime, RawSftpSession};
use crate::protocol::{Name, SftpHandle, SftpString, StatusCode};

struct DirectoryHandle {
    session: Arc<RawSftpSession>,
    handle: Option<SftpHandle>,
}

impl DirectoryHandle {
    async fn close(mut self) -> SftpResult<()> {
        if let Some(handle) = self.handle.take() {
            self.session.close(handle).await?;
        }
        Ok(())
    }
}

impl Drop for DirectoryHandle {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            self.session.close_detached(handle);
        }
    }
}

/// A directory cursor. Each batch contains one server NAME reply, in request order.
/// Dropping the cursor cancels pending requests and closes the remote handle.
pub struct DirectoryReader {
    pending: FuturesOrdered<BoxFuture<'static, SftpResult<Name>>>,
    directory: Option<DirectoryHandle>,
    parent: Arc<SftpString>,
    depth: usize,
    eof: bool,
}

impl DirectoryReader {
    /// Returns `None` only once EOF and all outstanding replies have been consumed.
    /// Empty NAME packets are allowed; they do not indicate EOF.
    pub async fn next_batch(&mut self) -> SftpResult<Option<ReadDir>> {
        if self.directory.is_none() {
            return Ok(None);
        }
        loop {
            if !self.eof {
                let directory = self.directory.as_ref().expect("open directory");
                while self.pending.len() < self.depth {
                    let session = directory.session.clone();
                    let handle = directory.handle.as_ref().expect("open handle").clone();
                    self.pending
                        .push_back(Box::pin(async move { session.readdir(handle).await }));
                }
            }
            match self.pending.next().await {
                Some(Ok(name)) => {
                    return Ok(Some(ReadDir {
                        parent: self.parent.clone(),
                        entries: name
                            .files
                            .into_iter()
                            .map(|file| {
                                (
                                    file.filename,
                                    file.attrs,
                                    crate::client::fs::listing_text(file.longname),
                                )
                            })
                            .collect(),
                    }))
                }
                Some(Err(Error::Status(status))) if status.status_code == StatusCode::Eof => {
                    // Later in-flight requests may still carry entries. Drain them.
                    self.eof = true;
                }
                Some(Err(error)) => {
                    self.pending.clear();
                    self.directory.take();
                    return Err(error);
                }
                None => {
                    if let Some(directory) = self.directory.take() {
                        directory.close().await?;
                    }
                    return Ok(None);
                }
            }
        }
    }
}

impl SftpSession {
    /// Opens an incremental directory cursor. `depth` is clamped to 1..=16;
    /// clients of servers requiring serialized requests should pass one.
    pub async fn open_dir_stream<P: Into<SftpString>>(
        &self,
        path: P,
        depth: usize,
    ) -> SftpResult<DirectoryReader> {
        let path = path.into();
        let parent = Arc::new(path.clone());
        let session = self.session.clone();
        // Own the OPENDIR reply even if the caller cancels before it arrives.
        let (sender, receiver) = tokio::sync::oneshot::channel();
        runtime::spawn(async move {
            let opened = session.opendir(path).await.map(|opened| DirectoryHandle {
                session: session.clone(),
                handle: Some(opened.handle),
            });
            let _ = sender.send(opened);
        });
        let directory = receiver
            .await
            .map_err(|_| Error::UnexpectedBehavior("directory opener stopped".into()))??;
        Ok(DirectoryReader {
            pending: FuturesOrdered::new(),
            directory: Some(directory),
            parent,
            depth: depth.clamp(1, 16),
            eof: false,
        })
    }
}

#[cfg(test)]
mod benchmark;
#[cfg(test)]
mod tests;
