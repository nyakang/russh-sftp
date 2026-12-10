use crate::client::SftpSession;
use crate::protocol::{File, FileAttributes, Handle, Name, Packet, StatusCode, Version};
use bytes::Bytes;
use tokio::io::{AsyncWriteExt, DuplexStream};

async fn read(server: &mut DuplexStream) -> Packet {
    let mut bytes = crate::utils::read_packet(server, 262144).await.unwrap();
    Packet::try_from(&mut bytes).unwrap()
}
async fn write(server: &mut DuplexStream, packet: Packet) {
    server
        .write_all(&Bytes::try_from(packet).unwrap())
        .await
        .unwrap();
}
async fn session() -> (SftpSession, DuplexStream) {
    let (client, mut server) = tokio::io::duplex(65536);
    let peer = async {
        assert!(matches!(read(&mut server).await, Packet::Init(_)));
        write(&mut server, Version::new().into()).await;
    };
    let (client, ()) = tokio::join!(SftpSession::new(client), peer);
    (client.unwrap(), server)
}
async fn open(server: &mut DuplexStream) {
    let Packet::OpenDir(request) = read(server).await else {
        panic!("expected OPENDIR")
    };
    write(
        server,
        Handle {
            id: request.id,
            handle: "dir".into(),
        }
        .into(),
    )
    .await;
}
async fn close(server: &mut DuplexStream) {
    let Packet::Close(request) = read(server).await else {
        panic!("expected CLOSE, not another READDIR")
    };
    write(server, Packet::status(request.id, StatusCode::Ok, "", "")).await;
}

#[tokio::test]
async fn pipeline_keeps_request_order_and_drains_entries_after_eof() {
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let (session, mut server) = session().await;
        let peer = async {
            open(&mut server).await;
            let mut requests = Vec::new();
            // No replies until the whole window is on the wire.
            for _ in 0..4 {
                let Packet::ReadDir(request) = read(&mut server).await else {
                    panic!("READDIR")
                };
                requests.push(request.id);
            }
            for index in (0..4).rev() {
                let packet = if index == 1 {
                    Packet::status(requests[index], StatusCode::Eof, "", "")
                } else {
                    Name {
                        id: requests[index],
                        files: vec![File::new(
                            vec![b'a' + index as u8, 0xff],
                            FileAttributes::empty(),
                        )],
                    }
                    .into()
                };
                write(&mut server, packet).await;
            }
            let mut additional = 0;
            loop {
                match read(&mut server).await {
                    Packet::ReadDir(request) => {
                        additional += 1;
                        assert!(additional <= 4);
                        write(
                            &mut server,
                            Packet::status(request.id, StatusCode::Eof, "", ""),
                        )
                        .await;
                    }
                    Packet::Close(request) => {
                        write(
                            &mut server,
                            Packet::status(request.id, StatusCode::Ok, "", ""),
                        )
                        .await;
                        break;
                    }
                    _ => panic!("unexpected request"),
                }
            }
        };
        let client = async {
            let mut cursor = session.open_dir_stream(b"/".to_vec(), 4).await.unwrap();
            let mut names = Vec::new();
            while let Some(batch) = cursor.next_batch().await.unwrap() {
                names.extend(batch.map(|entry| entry.file_name_bytes().to_vec()));
            }
            assert_eq!(
                names,
                [vec![b'a', 0xff], vec![b'c', 0xff], vec![b'd', 0xff]]
            );
            assert!(cursor.next_batch().await.unwrap().is_none());
        };
        tokio::join!(client, peer);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn serial_reader_yields_before_eof_and_drop_closes_handle() {
    let (session, mut server) = session().await;
    let peer = async {
        open(&mut server).await;
        let Packet::ReadDir(request) = read(&mut server).await else {
            panic!("READDIR")
        };
        write(
            &mut server,
            Name {
                id: request.id,
                files: vec![File::new("first", FileAttributes::empty())],
            }
            .into(),
        )
        .await;
        close(&mut server).await;
    };
    let client = async {
        let mut cursor = session.open_dir_stream("/", 1).await.unwrap();
        assert_eq!(cursor.next_batch().await.unwrap().unwrap().count(), 1);
        drop(cursor);
    };
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        tokio::join!(client, peer);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelled_open_closes_late_handle() {
    let (session, mut server) = session().await;
    let mut opening = Box::pin(session.open_dir_stream("/", 8));
    let request = tokio::select! {
        _ = &mut opening => panic!("opened before reply"),
        packet = read(&mut server) => match packet { Packet::OpenDir(request) => request, _ => panic!("OPENDIR") },
    };
    drop(opening);
    write(
        &mut server,
        Handle {
            id: request.id,
            handle: "late".into(),
        }
        .into(),
    )
    .await;
    tokio::time::timeout(std::time::Duration::from_secs(1), close(&mut server))
        .await
        .unwrap();
}

#[tokio::test]
async fn dropping_inflight_reader_closes_handle() {
    let (session, mut server) = session().await;
    let (cursor, ()) = tokio::join!(session.open_dir_stream("/", 1), open(&mut server));
    let mut cursor = cursor.unwrap();
    let mut next = Box::pin(cursor.next_batch());
    tokio::select! {
        _ = &mut next => panic!("batch before reply"),
        packet = read(&mut server) => assert!(matches!(packet, Packet::ReadDir(_))),
    }
    drop(next);
    drop(cursor);
    tokio::time::timeout(std::time::Duration::from_secs(1), close(&mut server))
        .await
        .unwrap();
}
