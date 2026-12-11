use std::{io, time::Duration};

use bytes::Bytes;
use tokio::io::{AsyncWriteExt, DuplexStream};

use super::File;
use crate::{
    client::SftpSession,
    protocol::{Attrs, FileAttributes, Handle, Packet, StatusCode, Version},
};

async fn receive(server: &mut DuplexStream) -> Packet {
    let mut bytes = tokio::time::timeout(
        Duration::from_secs(2),
        crate::utils::read_packet(server, 65536),
    )
    .await
    .expect("client should send a packet")
    .unwrap();
    Packet::try_from(&mut bytes).unwrap()
}

async fn reply(server: &mut DuplexStream, packet: Packet) {
    server
        .write_all(&Bytes::try_from(packet).unwrap())
        .await
        .unwrap();
}

async fn open_file() -> (File, DuplexStream) {
    let (client, mut server) = tokio::io::duplex(65536);
    let connect = SftpSession::new(client);
    let handshake = async {
        assert!(matches!(receive(&mut server).await, Packet::Init(_)));
        let mut version = Version::new();
        version
            .extensions
            .insert("fsync@openssh.com".into(), "1".into());
        reply(&mut server, version.into()).await;
    };
    let (session, ()) = tokio::join!(connect, handshake);
    let session = session.unwrap();
    let open = session.create("upload");
    let accept = async {
        let Packet::Open(request) = receive(&mut server).await else {
            panic!("expected OPEN");
        };
        reply(
            &mut server,
            Handle {
                id: request.id,
                handle: "file".into(),
            }
            .into(),
        )
        .await;
    };
    let (file, ()) = tokio::join!(open, accept);
    (file.unwrap(), server)
}

#[tokio::test]
async fn cancelled_drain_keeps_all_acks_and_leaves_handle_open_without_fsync() {
    let (mut file, mut server) = open_file().await;
    file.write_all(b"first").await.unwrap();
    file.write_all(b"second").await.unwrap();
    let Packet::Write(first) = receive(&mut server).await else {
        panic!("expected WRITE");
    };
    let Packet::Write(second) = receive(&mut server).await else {
        panic!("expected WRITE");
    };

    // A later ACK cannot complete the drain while an earlier write is pending.
    reply(&mut server, Packet::error(second.id, StatusCode::Ok)).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(20), file.drain_writes())
            .await
            .is_err()
    );
    reply(&mut server, Packet::error(first.id, StatusCode::Ok)).await;
    file.drain_writes().await.unwrap();

    let metadata = file.metadata();
    let respond = async {
        // Neither FSYNC nor CLOSE may appear before the caller's next operation.
        let Packet::Fstat(request) = receive(&mut server).await else {
            panic!("expected FSTAT");
        };
        reply(
            &mut server,
            Attrs {
                id: request.id,
                attrs: FileAttributes::empty(),
            }
            .into(),
        )
        .await;
    };
    let (result, ()) = tokio::join!(metadata, respond);
    result.unwrap();

    // The new API must not change the existing explicit flush behavior.
    let flush = file.flush();
    let respond = async {
        let Packet::Extended(request) = receive(&mut server).await else {
            panic!("expected FSYNC");
        };
        assert_eq!(request.request, "fsync@openssh.com");
        reply(&mut server, Packet::error(request.id, StatusCode::Ok)).await;
    };
    let (result, ()) = tokio::join!(flush, respond);
    result.unwrap();

    let close = file.shutdown();
    let respond = async {
        let Packet::Close(request) = receive(&mut server).await else {
            panic!("expected CLOSE");
        };
        reply(&mut server, Packet::error(request.id, StatusCode::Ok)).await;
    };
    let (result, ()) = tokio::join!(close, respond);
    result.unwrap();
}

#[tokio::test]
async fn drain_reports_write_failure_and_retains_remaining_acks() {
    let (mut file, mut server) = open_file().await;
    file.write_all(b"first").await.unwrap();
    file.write_all(b"second").await.unwrap();
    let Packet::Write(first) = receive(&mut server).await else {
        panic!("expected WRITE");
    };
    let Packet::Write(second) = receive(&mut server).await else {
        panic!("expected WRITE");
    };
    reply(&mut server, Packet::error(first.id, StatusCode::Failure)).await;
    assert_eq!(
        file.drain_writes().await.unwrap_err().kind(),
        io::ErrorKind::Other
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), file.drain_writes())
            .await
            .is_err()
    );
    reply(&mut server, Packet::error(second.id, StatusCode::Ok)).await;
    file.drain_writes().await.unwrap();
}

#[tokio::test]
async fn drain_reports_unacknowledged_write_timeout() {
    let (mut file, _server) = open_file().await;
    file.session.set_timeout(0);
    file.write_all(b"payload").await.unwrap();
    assert_eq!(
        file.drain_writes().await.unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
}
