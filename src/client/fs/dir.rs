use std::{collections::VecDeque, sync::Arc};

use super::Metadata;
use crate::protocol::{FileType, SftpString};

/// Entries returned by the [`ReadDir`] iterator.
#[derive(Debug)]
pub struct DirEntry {
    parent: Arc<SftpString>,
    file: SftpString,
    metadata: Metadata,
    longname: Option<Box<str>>,
}

// Keep the optional listing text bounded per entry. LimitedReadDir omits it
// entirely to preserve the caller's byte budget.
pub(crate) fn listing_text(text: String) -> Option<Box<str>> {
    (!text.is_empty() && text.len() <= 1024).then(|| text.into_boxed_str())
}

impl DirEntry {
    /// Server-provided v3 listing text, when nonempty and at most 1024 bytes.
    /// Unavailable for bounded directory reads. Never use this as a path.
    pub fn longname(&self) -> Option<&str> {
        self.longname.as_deref()
    }

    /// Returns the file name for the file that this entry points at.
    pub fn file_name(&self) -> SftpString {
        self.file.to_owned()
    }

    /// Returns the file type for the file that this entry points at.
    pub fn file_type(&self) -> FileType {
        self.metadata.file_type()
    }

    /// Returns the metadata for the file that this entry points at.
    pub fn metadata(&self) -> Metadata {
        self.metadata.to_owned()
    }

    /// Returns the full path of the file that this entry points at.
    ///
    /// The returned path is built by joining the path originally passed to
    /// [`SftpSession::read_dir`](crate::client::SftpSession::read_dir) with
    /// [`DirEntry::file_name`] using `/` as the separator (SFTP always uses
    /// POSIX-style paths on the wire). No canonicalization is performed, so a
    /// relative input yields a relative result — mirroring the behaviour of
    /// [`std::fs::DirEntry::path`].
    pub fn path(&self) -> SftpString {
        let mut path = SftpString::clone(&self.parent);
        let has_separator = path.is_empty() || path.as_bytes().ends_with(b"/");
        path.push_str(if has_separator { "" } else { "/" });
        path.push_str(&self.file);
        path
    }
}

/// Iterator over the entries in a remote directory.
pub struct ReadDir {
    pub(crate) parent: Arc<SftpString>,
    pub(crate) entries: VecDeque<(SftpString, Metadata, Option<Box<str>>)>,
}

impl Iterator for ReadDir {
    type Item = DirEntry;

    fn next(&mut self) -> Option<Self::Item> {
        match self.entries.pop_front() {
            None => None,
            Some(entry) if entry.0.as_bytes() == b"." || entry.0.as_bytes() == b".." => self.next(),
            Some(entry) => Some(DirEntry {
                parent: self.parent.clone(),
                file: entry.0,
                metadata: entry.1,
                longname: entry.2,
            }),
        }
    }
}

impl DirEntry {
    pub fn file_name_bytes(&self) -> &[u8] {
        self.file.as_bytes()
    }
    pub fn path_bytes(&self) -> Vec<u8> {
        self.path().into_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::listing_text;

    #[test]
    fn listing_text_omits_empty_and_oversized_values_without_truncation() {
        assert!(listing_text(String::new()).is_none());
        assert!(listing_text("x".repeat(1025)).is_none());
        assert_eq!(listing_text("example".into()).as_deref(), Some("example"));
    }
}
