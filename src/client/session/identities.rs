use super::{Error, SftpResult, SftpSession};
use crate::protocol::Packet;

pub(super) const EXTENSION: &str = "users-groups-by-id@openssh.com";

impl SftpSession {
    /// Resolve IDs in request order. Unsupported servers return None, unknown IDs
    /// have empty names. Keep names as bytes since servers may use local encodings.
    pub async fn users_groups_by_id(
        &self,
        uids: &[u32],
        gids: &[u32],
    ) -> SftpResult<Option<(Vec<Vec<u8>>, Vec<Vec<u8>>)>> {
        if !self.features.users_groups {
            return Ok(None);
        }
        let mut data = Vec::new();
        for ids in [uids, gids] {
            let len = u32::try_from(std::mem::size_of_val(ids))
                .map_err(|_| Error::Limited("ID list too large".into()))?;
            data.extend(len.to_be_bytes());
            for id in ids {
                data.extend(id.to_be_bytes());
            }
        }
        match self.session.extended(EXTENSION, data).await? {
            Packet::ExtendedReply(reply) => {
                let mut input = reply.data.as_slice();
                let users = names(&mut input, uids.len())?;
                let groups = names(&mut input, gids.len())?;
                if !input.is_empty() {
                    return Err(Error::UnexpectedPacket);
                }
                Ok(Some((users, groups)))
            }
            Packet::Status(status) => Err(status.into()),
            _ => Err(Error::UnexpectedPacket),
        }
    }
}

fn string<'a>(input: &mut &'a [u8]) -> SftpResult<&'a [u8]> {
    let (len, rest) = input
        .split_first_chunk::<4>()
        .ok_or(Error::UnexpectedPacket)?;
    let (value, tail) = rest
        .split_at_checked(u32::from_be_bytes(*len) as usize)
        .ok_or(Error::UnexpectedPacket)?;
    *input = tail;
    Ok(value)
}

fn names(input: &mut &[u8], count: usize) -> SftpResult<Vec<Vec<u8>>> {
    let mut list = string(input)?;
    let mut result = Vec::new();
    for _ in 0..count {
        result.push(string(&mut list)?.to_vec());
    }
    if !list.is_empty() {
        return Err(Error::UnexpectedPacket);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::names;
    #[test]
    fn rejects_invalid_lengths_and_name_counts() {
        assert!(names(&mut &b"\xff\xff\xff\xff"[..], 1).is_err());
        assert!(names(&mut &b"\0\0\0\x04\0\0\0\x01"[..], 1).is_err());
        assert!(names(&mut &b"\0\0\0\x04\0\0\0\0"[..], 0).is_err());
        assert!(names(&mut &b"\0\0\0\0"[..], 1).is_err());
    }
}
