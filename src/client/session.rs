mod directory;
mod identities;
pub use directory::DirectoryReader;
#[cfg(feature = "raw-string")]
mod limited_dir;
#[cfg(feature = "raw-string")]
pub use limited_dir::LimitedReadDir;

use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::{
    error::Error,
    fs::{File, Metadata, ReadDir},
    rawsession::{Limits, SftpResult},
    RawSftpSession,
};
use crate::{
    client::Config,
    extensions::{self, Statvfs},
    protocol::{FileAttributes, OpenFlags, SftpString, StatusCode},
};

#[derive(Debug, Clone, Copy)]
pub(crate) struct Features {
    pub hardlink: bool,
    pub posix_rename: bool,
    pub fsync: bool,
    pub statvfs: bool,
    pub expand_path: bool,
    pub users_groups: bool,
    pub limits: Option<Limits>,
    pub max_concurrent_reads: usize,
    pub max_concurrent_writes: usize,
    pub max_write_packet_len: u32,
    pub max_packet_len: u32,
}

/// High-level SFTP implementation for easy interaction with a remote file system.
/// Contains most methods similar to the native [filesystem](std::fs)
pub struct SftpSession {
    session: Arc<RawSftpSession>,
    features: Features,
}

impl SftpSession {
    /// Creates a new session by initializing the protocol and extensions
    pub async fn new<S>(stream: S) -> SftpResult<Self>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self::new_with_config(stream, Config::default()).await
    }

    /// Creates a new session with custom configuration
    pub async fn new_with_config<S>(stream: S, cfg: Config) -> SftpResult<Self>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let max_concurrent_reads = cfg.max_concurrent_reads.max(1);
        let max_concurrent_writes = cfg.max_concurrent_writes.max(1);
        let max_write_packet_len = cfg.max_write_packet_len;
        let max_packet_len = cfg.max_packet_len;
        let mut session = RawSftpSession::new_with_config(stream, cfg);

        let version = session.init().await?;
        let has_extension = |name, ver| version.extensions.get(name).is_some_and(|v| v == ver);

        let mut features = Features {
            hardlink: has_extension(extensions::HARDLINK, "1"),
            posix_rename: has_extension(extensions::POSIX_RENAME, "1"),
            fsync: has_extension(extensions::FSYNC, "1"),
            statvfs: has_extension(extensions::STATVFS, "2"),
            expand_path: has_extension(extensions::EXPAND_PATH, "1"),
            users_groups: has_extension(identities::EXTENSION, "1"),
            limits: None,
            max_concurrent_reads,
            max_concurrent_writes,
            max_write_packet_len,
            max_packet_len,
        };

        if has_extension(extensions::LIMITS, "1") {
            let limits = Limits::from(session.limits().await?);
            session.set_limits(limits);
            features.limits = Some(limits);
            if let Some(plen) = limits.packet_len {
                features.max_packet_len = (plen as u32).min(max_packet_len);
            }
        }

        Ok(Self {
            session: Arc::new(session),
            features,
        })
    }

    /// Set the maximum response time in seconds.
    /// Default: 10 seconds
    pub fn set_timeout(&self, secs: u64) {
        self.session.set_timeout(secs);
    }

    /// Returns limits advertised by the server via the `limits@openssh.com`
    /// extension, when available.
    pub fn limits(&self) -> Option<Limits> {
        self.features.limits
    }

    /// Returns the effective maximum packet length after applying server limits.
    pub fn effective_max_packet_len(&self) -> u32 {
        self.features.max_packet_len
    }

    /// Returns the maximum number of open handles advertised by the server.
    pub fn max_open_handles(&self) -> Option<u64> {
        self.features.limits.and_then(|limits| limits.open_handles)
    }

    /// Closes the inner channel stream.
    pub async fn close(&self) -> SftpResult<()> {
        self.session.close_session()
    }

    /// Attempts to open a file in read-only mode.
    pub async fn open<T: Into<SftpString>>(&self, filename: T) -> SftpResult<File> {
        self.open_with_flags(filename, OpenFlags::READ).await
    }

    /// Opens a file in write-only mode.
    ///
    /// This function will create a file if it does not exist, and will truncate it if it does.
    pub async fn create<T: Into<SftpString>>(&self, filename: T) -> SftpResult<File> {
        self.open_with_flags(
            filename,
            OpenFlags::CREATE | OpenFlags::TRUNCATE | OpenFlags::WRITE,
        )
        .await
    }

    /// Attempts to open or create the file in the specified mode
    pub async fn open_with_flags<T: Into<SftpString>>(
        &self,
        filename: T,
        flags: OpenFlags,
    ) -> SftpResult<File> {
        self.open_with_flags_and_attributes(filename, flags, FileAttributes::empty())
            .await
    }

    /// Attempts to open or create the file in the specified mode and with specified file attributes
    pub async fn open_with_flags_and_attributes<T: Into<SftpString>>(
        &self,
        filename: T,
        flags: OpenFlags,
        attributes: FileAttributes,
    ) -> SftpResult<File> {
        let handle = self.session.open(filename, flags, attributes).await?.handle;
        Ok(File::new(self.session.clone(), handle, self.features))
    }

    /// Requests the remote party for the absolute from the relative path.
    pub async fn canonicalize<T: Into<SftpString>>(&self, path: T) -> SftpResult<SftpString> {
        let name = self.session.realpath(path).await?;
        match name.files.first() {
            Some(file) => Ok(file.filename.to_owned()),
            None => Err(Error::UnexpectedBehavior("no file".to_owned())),
        }
    }

    /// Creates a new empty directory.
    pub async fn create_dir<T: Into<SftpString>>(&self, path: T) -> SftpResult<()> {
        self.session
            .mkdir(path, FileAttributes::empty())
            .await
            .map(|_| ())
    }

    /// Reads the contents of a file located at the specified path to the end.
    pub async fn read<P: Into<SftpString>>(&self, path: P) -> SftpResult<Vec<u8>> {
        let mut file = self.open(path).await?;
        let mut buffer = Vec::new();

        file.read_to_end(&mut buffer).await?;
        file.close().await?;

        Ok(buffer)
    }

    /// Writes the contents to a file whose path is specified.
    ///
    /// This function will create a file if it does not exist, and will truncate it if it does.
    pub async fn write<P: Into<SftpString>>(&self, path: P, data: &[u8]) -> SftpResult<()> {
        let mut file = self.create(path).await?;
        file.write_all(data).await?;
        file.flush().await?;
        file.close().await?;
        Ok(())
    }

    /// Checks a file or folder exists at the specified path
    pub async fn try_exists<P: Into<SftpString>>(&self, path: P) -> SftpResult<bool> {
        match self.metadata(path).await {
            Ok(_) => Ok(true),
            Err(Error::Status(status)) if status.status_code == StatusCode::NoSuchFile => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Returns an iterator over the entries within a directory.
    pub async fn read_dir<P: Into<SftpString>>(&self, path: P) -> SftpResult<ReadDir> {
        let path: SftpString = path.into();
        let parent = Arc::new(path.clone());

        let handle = self.session.opendir(path).await?.handle;
        let mut files = vec![];

        loop {
            match self.session.readdir(handle.clone()).await {
                Ok(name) => files.extend(name.files.into_iter().map(|f| {
                    (
                        f.filename,
                        f.attrs,
                        crate::client::fs::listing_text(f.longname),
                    )
                })),
                Err(Error::Status(status)) if status.status_code == StatusCode::Eof => break,
                Err(err) => {
                    let _ = self.session.close_nowait(handle);
                    return Err(err);
                }
            }
        }

        self.session.close(handle).await?;

        Ok(ReadDir {
            parent,
            entries: files.into(),
        })
    }

    /// Reads a symbolic link, returning the file that the link points to.
    pub async fn read_link<P: Into<SftpString>>(&self, path: P) -> SftpResult<SftpString> {
        let name = self.session.readlink(path).await?;
        match name.files.first() {
            Some(file) => Ok(file.filename.to_owned()),
            None => Err(Error::UnexpectedBehavior("no file".to_owned())),
        }
    }

    /// Removes the specified folder.
    pub async fn remove_dir<P: Into<SftpString>>(&self, path: P) -> SftpResult<()> {
        self.session.rmdir(path).await.map(|_| ())
    }

    /// Removes the specified file.
    pub async fn remove_file<T: Into<SftpString>>(&self, filename: T) -> SftpResult<()> {
        self.session.remove(filename).await.map(|_| ())
    }

    /// Rename a file or directory to a new name.
    pub async fn rename<O, N>(&self, oldpath: O, newpath: N) -> SftpResult<()>
    where
        O: Into<SftpString>,
        N: Into<SftpString>,
    {
        self.session.rename(oldpath, newpath).await.map(|_| ())
    }

    /// Rename a file or directory to a new name using raw SFTP path bytes.
    #[cfg(feature = "raw-string")]
    pub async fn rename_bytes<O, N>(&self, oldpath: O, newpath: N) -> SftpResult<()>
    where
        O: Into<Vec<u8>>,
        N: Into<Vec<u8>>,
    {
        self.session
            .rename_bytes(oldpath.into(), newpath.into())
            .await
            .map(|_| ())
    }

    /// Atomically replace a destination using the OpenSSH POSIX rename extension.
    /// Unsupported servers fail without deleting or modifying either path.
    #[cfg(feature = "raw-string")]
    pub async fn posix_rename_bytes(&self, oldpath: Vec<u8>, newpath: Vec<u8>) -> SftpResult<()> {
        if !self.features.posix_rename {
            return Err(Error::UnexpectedBehavior(
                "server does not support atomic POSIX rename".into(),
            ));
        }
        let data = posix_rename_payload(&oldpath, &newpath)?;
        match self
            .session
            .extended("posix-rename@openssh.com", data)
            .await?
        {
            crate::protocol::Packet::Status(status) if status.status_code == StatusCode::Ok => {
                Ok(())
            }
            crate::protocol::Packet::Status(status) => Err(status.into()),
            _ => Err(Error::UnexpectedPacket),
        }
    }

    /// Creates a symlink of the specified target.
    pub async fn symlink<P, T>(&self, path: P, target: T) -> SftpResult<()>
    where
        P: Into<SftpString>,
        T: Into<SftpString>,
    {
        self.session.symlink(path, target).await.map(|_| ())
    }

    /// Creates a symlink of the specified target using raw SFTP path bytes.
    #[cfg(feature = "raw-string")]
    pub async fn symlink_bytes<P, T>(&self, path: P, target: T) -> SftpResult<()>
    where
        P: Into<Vec<u8>>,
        T: Into<Vec<u8>>,
    {
        self.session
            .symlink_bytes(path.into(), target.into())
            .await
            .map(|_| ())
    }

    /// Creates a symlink using OpenSSH SFTP argument ordering.
    ///
    /// OpenSSH's `SSH_FXP_SYMLINK` implementation expects `(target, link)`,
    /// which is the reverse of the order documented by the old draft protocol.
    pub async fn symlink_openssh<T, L>(&self, target: T, link: L) -> SftpResult<()>
    where
        T: Into<SftpString>,
        L: Into<SftpString>,
    {
        self.session.symlink_openssh(target, link).await.map(|_| ())
    }

    /// Creates an OpenSSH-ordered symlink using raw SFTP path bytes.
    #[cfg(feature = "raw-string")]
    pub async fn symlink_openssh_bytes<T, L>(&self, target: T, link: L) -> SftpResult<()>
    where
        T: Into<Vec<u8>>,
        L: Into<Vec<u8>>,
    {
        self.session
            .symlink_openssh_bytes(target.into(), link.into())
            .await
            .map(|_| ())
    }

    /// Queries metadata about the remote file.
    pub async fn metadata<P: Into<SftpString>>(&self, path: P) -> SftpResult<Metadata> {
        Ok(self.session.stat(path).await?.attrs)
    }

    /// Sets metadata for a remote file.
    pub async fn set_metadata<P: Into<SftpString>>(
        &self,
        path: P,
        metadata: Metadata,
    ) -> Result<(), Error> {
        self.session.setstat(path, metadata).await.map(|_| ())
    }

    pub async fn symlink_metadata<P: Into<SftpString>>(&self, path: P) -> SftpResult<Metadata> {
        Ok(self.session.lstat(path).await?.attrs)
    }

    pub async fn hardlink<O, N>(&self, oldpath: O, newpath: N) -> SftpResult<bool>
    where
        O: Into<SftpString>,
        N: Into<SftpString>,
    {
        if !self.features.hardlink {
            return Ok(false);
        }

        self.session.hardlink(oldpath, newpath).await.map(|_| true)
    }

    /// Rename a file or directory to a new name, atomically replacing the destination if it exists.
    /// Returns `Ok(false)` if the remote SFTP server does not support `posix-rename@openssh.com` extension v1.
    pub async fn posix_rename<O, N>(&self, oldpath: O, newpath: N) -> SftpResult<bool>
    where
        O: Into<SftpString>,
        N: Into<SftpString>,
    {
        if !self.features.posix_rename {
            return Ok(false);
        }

        self.session
            .posix_rename(oldpath, newpath)
            .await
            .map(|_| true)
    }

    /// Performs a statvfs on the remote file system path.
    /// Returns `Ok(None)` if the remote SFTP server does not support `statvfs@openssh.com` extension v2.
    pub async fn fs_info<P: Into<SftpString>>(&self, path: P) -> SftpResult<Option<Statvfs>> {
        if !self.features.statvfs {
            return Ok(None);
        }

        self.session.statvfs(path).await.map(Some)
    }

    /// Expands a `~`/`~user`-prefixed or relative path and returns its canonicalized absolute form.
    /// Returns `Ok(None)` if the remote SFTP server does not support `expand-path@openssh.com` extension v1.
    pub async fn expand_path<P: Into<SftpString>>(
        &self,
        path: P,
    ) -> SftpResult<Option<SftpString>> {
        if !self.features.expand_path {
            return Ok(None);
        }

        let name = self.session.expand_path(path).await?;
        match name.files.first() {
            Some(file) => Ok(Some(file.filename.to_owned())),
            None => Err(Error::UnexpectedBehavior("no file".to_owned())),
        }
    }
}

#[cfg(feature = "raw-string")]
impl SftpSession {
    pub async fn open_bytes<P: Into<Vec<u8>>>(&self, path: P) -> SftpResult<File> {
        self.open(path.into()).await
    }
    pub async fn create_bytes<P: Into<Vec<u8>>>(&self, path: P) -> SftpResult<File> {
        self.create(path.into()).await
    }
    pub async fn canonicalize_bytes<P: Into<Vec<u8>>>(&self, path: P) -> SftpResult<Vec<u8>> {
        self.canonicalize(path.into())
            .await
            .map(SftpString::into_bytes)
    }
    pub async fn create_dir_bytes<P: Into<Vec<u8>>>(&self, path: P) -> SftpResult<()> {
        self.create_dir(path.into()).await
    }
    pub async fn read_bytes<P: Into<Vec<u8>>>(&self, path: P) -> SftpResult<Vec<u8>> {
        self.read(path.into()).await
    }
    pub async fn try_exists_bytes<P: Into<Vec<u8>>>(&self, path: P) -> SftpResult<bool> {
        self.try_exists(path.into()).await
    }
    pub async fn read_dir_bytes<P: Into<Vec<u8>>>(&self, path: P) -> SftpResult<ReadDir> {
        self.read_dir(path.into()).await
    }
    pub async fn read_link_bytes<P: Into<Vec<u8>>>(&self, path: P) -> SftpResult<Vec<u8>> {
        self.read_link(path.into())
            .await
            .map(SftpString::into_bytes)
    }
    pub async fn remove_dir_bytes<P: Into<Vec<u8>>>(&self, path: P) -> SftpResult<()> {
        self.remove_dir(path.into()).await
    }
    pub async fn remove_file_bytes<P: Into<Vec<u8>>>(&self, path: P) -> SftpResult<()> {
        self.remove_file(path.into()).await
    }
    pub async fn metadata_bytes<P: Into<Vec<u8>>>(&self, path: P) -> SftpResult<Metadata> {
        self.metadata(path.into()).await
    }
    pub async fn symlink_metadata_bytes<P: Into<Vec<u8>>>(&self, path: P) -> SftpResult<Metadata> {
        self.symlink_metadata(path.into()).await
    }
    pub async fn expand_path_bytes<P: Into<Vec<u8>>>(
        &self,
        path: P,
    ) -> SftpResult<Option<Vec<u8>>> {
        self.expand_path(path.into())
            .await
            .map(|value| value.map(SftpString::into_bytes))
    }
    pub async fn write_bytes<P: Into<Vec<u8>>>(&self, path: P, data: &[u8]) -> SftpResult<()> {
        let mut file = self
            .open_with_flags_bytes(path.into(), OpenFlags::WRITE)
            .await?;
        file.write_all(data).await?;
        file.flush().await?;
        file.close().await?;
        Ok(())
    }
    pub async fn open_with_flags_bytes(&self, path: Vec<u8>, flags: OpenFlags) -> SftpResult<File> {
        self.open_with_flags(path, flags).await
    }
    pub async fn open_with_flags_and_attributes_bytes(
        &self,
        path: Vec<u8>,
        flags: OpenFlags,
        attrs: FileAttributes,
    ) -> SftpResult<File> {
        self.open_with_flags_and_attributes(path, flags, attrs)
            .await
    }
    pub async fn set_metadata_bytes<P: Into<Vec<u8>>>(
        &self,
        path: P,
        attrs: Metadata,
    ) -> SftpResult<()> {
        self.set_metadata(path.into(), attrs).await
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use tokio::{
        io::{AsyncSeekExt, DuplexStream},
        sync::mpsc,
    };

    use super::*;
    use crate::{
        protocol::{self, Data, Handle, Name, Packet, Version},
        utils::read_packet,
    };

    /// Answers each client packet with the one returned by `reply`
    fn serve<F>(mut stream: DuplexStream, mut reply: F)
    where
        F: FnMut(Packet) -> Packet + Send + 'static,
    {
        tokio::spawn(async move {
            while let Ok(mut bytes) = read_packet(&mut stream, 1024).await {
                let packet = reply(Packet::try_from(&mut bytes).unwrap());
                let bytes = Bytes::try_from(packet).unwrap();
                stream.write_all(&bytes).await.unwrap();
            }
        });
    }

    #[tokio::test]
    async fn users_groups_by_id_negotiates_and_preserves_order() {
        for supported in [false, true] {
            let (client, server) = tokio::io::duplex(1024);
            serve(server, move |packet| match packet {
                Packet::Init(_) => {
                    let mut version = Version::new();
                    if supported {
                        version
                            .extensions
                            .insert("users-groups-by-id@openssh.com".into(), "1".into());
                    }
                    version.into()
                }
                Packet::Extended(request) => {
                    assert!(supported);
                    assert_eq!(request.request, "users-groups-by-id@openssh.com");
                    assert_eq!(
                        request.data,
                        b"\0\0\0\x08\0\0\x03\xe9\0\0\0\x01\0\0\0\x04\0\0\0\x02"
                    );
                    protocol::ExtendedReply {
                        id: request.id,
                        data: b"\0\0\0\x0b\0\0\0\x03www\0\0\0\0\0\0\0\x07\0\0\0\x03dev".to_vec(),
                    }
                    .into()
                }
                _ => unreachable!(),
            });
            let session = SftpSession::new(client).await.unwrap();
            assert_eq!(
                session.users_groups_by_id(&[1001, 1], &[2]).await.unwrap(),
                supported.then(|| (vec![b"www".to_vec(), vec![]], vec![b"dev".to_vec()]))
            );
        }
    }

    #[cfg(feature = "raw-string")]
    #[tokio::test]
    async fn byte_path_adapters_keep_non_utf8_and_write_without_truncating() {
        let (client, server) = tokio::io::duplex(1024);
        let (tx, mut rx) = mpsc::unbounded_channel();
        serve(server, move |packet| match packet {
            Packet::Init(_) => {
                let mut version = Version::new();
                version
                    .extensions
                    .insert(extensions::EXPAND_PATH.to_owned(), "1".to_owned());
                version.into()
            }
            Packet::Open(open) => {
                assert_eq!(open.filename.as_bytes(), b"file-\xff");
                assert_eq!(open.pflags.bits(), OpenFlags::WRITE.bits());
                Handle {
                    id: open.id,
                    handle: b"\x80".into(),
                }
                .into()
            }
            Packet::RealPath(path) => {
                assert_eq!(path.path.as_bytes(), b"file-\xff");
                Name {
                    id: path.id,
                    files: vec![protocol::File::dummy(b"/file-\xff")],
                }
                .into()
            }
            Packet::ReadLink(path) => {
                assert_eq!(path.path.as_bytes(), b"link-\xff");
                Name {
                    id: path.id,
                    files: vec![protocol::File::dummy(b"file-\xff")],
                }
                .into()
            }
            Packet::Extended(request) => {
                assert_eq!(request.request, extensions::EXPAND_PATH);
                // SFTP strings are a big-endian byte count followed by unchanged bytes.
                tx.send(request.data).unwrap();
                Name {
                    id: request.id,
                    files: vec![protocol::File::dummy(b"/file-\xff")],
                }
                .into()
            }
            packet => Packet::error(packet.get_request_id(), StatusCode::Ok),
        });
        let session = SftpSession::new(client).await.unwrap();
        session
            .write_bytes(b"file-\xff".to_vec(), b"data")
            .await
            .unwrap();
        assert_eq!(
            session
                .canonicalize_bytes(b"file-\xff".to_vec())
                .await
                .unwrap(),
            b"/file-\xff"
        );
        assert_eq!(
            session
                .read_link_bytes(b"link-\xff".to_vec())
                .await
                .unwrap(),
            b"file-\xff"
        );
        assert_eq!(
            session
                .expand_path_bytes(b"file-\xff".to_vec())
                .await
                .unwrap(),
            Some(b"/file-\xff".to_vec())
        );
        assert_eq!(rx.recv().await.unwrap(), b"\0\0\0\x06file-\xff");
    }

    #[tokio::test]
    async fn read_dir_keeps_server_order() {
        let (client, server) = tokio::io::duplex(1024);
        let mut batches = [vec!["a", "b", "c"], vec!["d", "e"]].into_iter();

        serve(server, move |packet| match packet {
            Packet::Init(_) => Version::new().into(),
            Packet::OpenDir(opendir) => Handle {
                id: opendir.id,
                handle: opendir.path.into(),
            }
            .into(),
            Packet::ReadDir(readdir) => match batches.next() {
                Some(names) => Name {
                    id: readdir.id,
                    files: names.into_iter().map(protocol::File::dummy).collect(),
                }
                .into(),
                None => Packet::error(readdir.id, StatusCode::Eof),
            },
            packet => Packet::error(packet.get_request_id(), StatusCode::Ok),
        });

        let sftp = SftpSession::new(client).await.unwrap();
        let names: Vec<_> = sftp
            .read_dir("/")
            .await
            .unwrap()
            .map(|entry| entry.file_name())
            .collect();

        assert_eq!(names, ["a", "b", "c", "d", "e"]);
    }

    #[cfg(feature = "raw-string")]
    #[tokio::test]
    async fn read_dir_keeps_non_utf8_names() {
        let (client, server) = tokio::io::duplex(1024);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut names = [b"\xbf"].into_iter();

        serve(server, move |packet| match packet {
            Packet::Init(_) => Version::new().into(),
            Packet::OpenDir(opendir) => Handle {
                id: opendir.id,
                handle: opendir.path.into(),
            }
            .into(),
            Packet::ReadDir(readdir) => match names.next() {
                Some(name) => Name {
                    id: readdir.id,
                    files: vec![protocol::File::dummy(name)],
                }
                .into(),
                None => Packet::error(readdir.id, StatusCode::Eof),
            },
            Packet::Remove(remove) => {
                tx.send(remove.filename).unwrap();
                Packet::error(remove.id, StatusCode::Ok)
            }
            packet => Packet::error(packet.get_request_id(), StatusCode::Ok),
        });

        let sftp = SftpSession::new(client).await.unwrap();
        let entry = sftp.read_dir("dir").await.unwrap().next().unwrap();
        assert_eq!(entry.file_name().to_string(), "\u{fffd}");

        sftp.remove_file(entry.path()).await.unwrap();
        assert_eq!(rx.recv().await.unwrap().as_bytes(), b"dir/\xbf");
    }

    #[tokio::test]
    async fn handle_bytes_are_kept() {
        let (client, server) = tokio::io::duplex(1024);
        let (tx, mut rx) = mpsc::unbounded_channel();

        serve(server, move |packet| match packet {
            Packet::Init(_) => Version::new().into(),
            Packet::Open(open) => Handle {
                id: open.id,
                handle: b"\0\0\0\x80".into(),
            }
            .into(),
            Packet::Close(close) => {
                tx.send(close.handle).unwrap();
                Packet::error(close.id, StatusCode::Ok)
            }
            packet => Packet::error(packet.get_request_id(), StatusCode::Ok),
        });

        let sftp = SftpSession::new(client).await.unwrap();
        sftp.open("file").await.unwrap().close().await.unwrap();
        assert_eq!(rx.recv().await.unwrap().as_bytes(), b"\0\0\0\x80");
    }

    #[tokio::test]
    async fn read_dir_closes_handle_on_error() {
        let (client, server) = tokio::io::duplex(1024);
        let (tx, mut rx) = mpsc::unbounded_channel();

        serve(server, move |packet| match packet {
            Packet::Init(_) => Version::new().into(),
            Packet::OpenDir(opendir) => Handle {
                id: opendir.id,
                handle: opendir.path.into(),
            }
            .into(),
            Packet::Close(close) => {
                tx.send(close.handle).unwrap();
                Packet::error(close.id, StatusCode::Ok)
            }
            packet => Packet::error(packet.get_request_id(), StatusCode::Failure),
        });

        let sftp = SftpSession::new(client).await.unwrap();
        assert!(sftp.read_dir("dir").await.is_err());
        assert_eq!(rx.recv().await.unwrap().as_bytes(), b"dir");
    }

    #[tokio::test]
    async fn seek_resets_read_chunk_len() {
        let (client, server) = tokio::io::duplex(1024);
        let (tx, mut rx) = mpsc::unbounded_channel();

        serve(server, move |packet| match packet {
            Packet::Init(_) => Version::new().into(),
            Packet::Open(open) => Handle {
                id: open.id,
                handle: open.filename.into(),
            }
            .into(),
            Packet::Read(read) => {
                tx.send(read.len).unwrap();
                Data {
                    id: read.id,
                    data: vec![0; 10],
                }
                .into()
            }
            packet => Packet::error(packet.get_request_id(), StatusCode::Ok),
        });

        let sftp = SftpSession::new(client).await.unwrap();
        let mut file = sftp.open("file").await.unwrap();

        // Each read is short, the second one must probe the full length again
        for _ in 0..2 {
            file.read_exact(&mut [0; 10]).await.unwrap();
            file.rewind().await.unwrap();
        }

        assert_eq!(rx.recv().await, rx.recv().await);
    }

    #[tokio::test]
    async fn write_creates_and_truncates() {
        let (client, server) = tokio::io::duplex(1024);
        let (tx, mut rx) = mpsc::unbounded_channel();

        serve(server, move |packet| match packet {
            Packet::Init(_) => Version::new().into(),
            Packet::Open(open) => {
                tx.send(open.pflags).unwrap();
                Handle {
                    id: open.id,
                    handle: open.filename.into(),
                }
                .into()
            }
            packet => Packet::error(packet.get_request_id(), StatusCode::Ok),
        });

        let sftp = SftpSession::new(client).await.unwrap();
        sftp.write("file", b"data").await.unwrap();

        let flags = rx.recv().await.unwrap();
        assert!(flags.contains(OpenFlags::CREATE | OpenFlags::TRUNCATE | OpenFlags::WRITE));
    }

    #[tokio::test]
    async fn posix_rename_requires_extension() {
        for supported in [true, false] {
            let (client, server) = tokio::io::duplex(1024);
            let (tx, mut rx) = mpsc::unbounded_channel();

            serve(server, move |packet| match packet {
                Packet::Init(_) => {
                    let mut version = Version::new();
                    if supported {
                        let name = extensions::POSIX_RENAME.to_owned();
                        version.extensions.insert(name, "1".to_owned());
                    }
                    version.into()
                }
                Packet::Extended(extended) => {
                    tx.send((extended.request, extended.data)).unwrap();
                    Packet::error(extended.id, StatusCode::Ok)
                }
                packet => Packet::error(packet.get_request_id(), StatusCode::OpUnsupported),
            });

            let sftp = SftpSession::new(client).await.unwrap();
            assert_eq!(sftp.posix_rename("old", "new").await.unwrap(), supported);

            let request = (
                extensions::POSIX_RENAME.to_owned(),
                b"\0\0\0\x03old\0\0\0\x03new".to_vec(),
            );
            assert_eq!(rx.try_recv().ok(), supported.then_some(request));
        }
    }
}

#[cfg(any(feature = "raw-string", test))]
fn posix_rename_payload(oldpath: &[u8], newpath: &[u8]) -> SftpResult<Vec<u8>> {
    let mut data = Vec::new();
    for path in [oldpath, newpath] {
        let length = u32::try_from(path.len())
            .map_err(|_| Error::Limited("path exceeds SFTP string length".into()))?;
        data.extend_from_slice(&length.to_be_bytes());
        data.extend_from_slice(path);
    }
    Ok(data)
}

#[cfg(test)]
mod fork_tests {
    use super::*;

    impl SftpSession {
        fn for_test_with_limits(limits: Option<Limits>, max_packet_len: u32) -> Self {
            let stream = tokio::io::duplex(64).0;
            Self {
                session: Arc::new(RawSftpSession::new(stream)),
                features: Features {
                    posix_rename: false,
                    hardlink: false,
                    fsync: false,
                    statvfs: false,
                    expand_path: false,
                    users_groups: false,
                    limits,
                    max_concurrent_reads: 8,
                    max_concurrent_writes: 8,
                    max_write_packet_len: 32_768,
                    max_packet_len,
                },
            }
        }
    }

    #[test]
    fn posix_rename_payload_preserves_non_utf8_and_argument_order() {
        assert_eq!(
            posix_rename_payload(b"old-\xff", b"new").unwrap(),
            b"\0\0\0\x05old-\xff\0\0\0\x03new"
        );
    }

    #[tokio::test]
    async fn unsupported_posix_rename_fails_without_sending_a_request() {
        let session = SftpSession::for_test_with_limits(None, 262_144);
        assert!(matches!(
            session
                .posix_rename_bytes(b"old".to_vec(), b"new".to_vec())
                .await,
            Err(Error::UnexpectedBehavior(_))
        ));
    }

    #[tokio::test]
    async fn exposes_server_limits_and_effective_packet_len() {
        let limits = Limits {
            packet_len: Some(65_536),
            read_len: Some(32_768),
            write_len: Some(32_768),
            open_handles: Some(128),
        };
        let session = SftpSession::for_test_with_limits(Some(limits), 65_536);

        assert_eq!(session.limits(), Some(limits));
        assert_eq!(session.effective_max_packet_len(), 65_536);
        assert_eq!(session.max_open_handles(), Some(128));
    }

    #[tokio::test]
    async fn max_open_handles_is_none_without_limits_extension() {
        let session = SftpSession::for_test_with_limits(None, 262_144);

        assert_eq!(session.limits(), None);
        assert_eq!(session.effective_max_packet_len(), 262_144);
        assert_eq!(session.max_open_handles(), None);
    }
}
