//! Repeatable synthetic latency measurements, with no user paths or server data.
use crate::client::SftpSession;
use crate::protocol::{File, FileAttributes, Handle, Name, Packet, StatusCode, Version};
use bytes::Bytes;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;

async fn measure(count: usize, latency: u64, depth: Option<usize>) -> (Duration, Duration, usize) {
    let (client, server) = tokio::io::duplex(1024 * 1024);
    let (mut reader, writer) = tokio::io::split(server);
    let writer = Arc::new(tokio::sync::Mutex::new(writer));
    let requests = Arc::new(AtomicUsize::new(0));
    let counted = requests.clone();
    let peer = tokio::spawn(async move {
        let mut cursor = 0;
        while let Ok(mut bytes) = crate::utils::read_packet(&mut reader, 262144).await {
            let request = Packet::try_from(&mut bytes).unwrap();
            let delayed = matches!(request, Packet::ReadDir(_));
            let response = match request {
                Packet::Init(_) => Version::new().into(),
                Packet::OpenDir(request) => Handle {
                    id: request.id,
                    handle: "directory".into(),
                }
                .into(),
                Packet::ReadDir(request) => {
                    counted.fetch_add(1, Ordering::Relaxed);
                    let end = (cursor + 512).min(count);
                    let response = if cursor == end {
                        Packet::status(request.id, StatusCode::Eof, "", "")
                    } else {
                        Name {
                            id: request.id,
                            files: (cursor..end)
                                .map(|index| {
                                    File::new(format!("file{index:06}"), FileAttributes::empty())
                                })
                                .collect(),
                        }
                        .into()
                    };
                    cursor = end;
                    response
                }
                Packet::Close(request) => Packet::status(request.id, StatusCode::Ok, "", ""),
                _ => panic!("unexpected benchmark request"),
            };
            let writer = writer.clone();
            tokio::spawn(async move {
                if delayed && latency > 0 {
                    tokio::time::sleep(Duration::from_millis(latency)).await;
                }
                let _ = writer
                    .lock()
                    .await
                    .write_all(&Bytes::try_from(response).unwrap())
                    .await;
            });
        }
    });
    let session = SftpSession::new(client).await.unwrap();
    let start = Instant::now();
    let first;
    if let Some(depth) = depth {
        let mut directory = session.open_dir_stream("/", depth).await.unwrap();
        let batch = directory.next_batch().await.unwrap().unwrap();
        first = start.elapsed();
        let mut actual = batch.count();
        while let Some(batch) = directory.next_batch().await.unwrap() {
            actual += batch.count();
        }
        assert_eq!(actual, count);
    } else {
        assert_eq!(session.read_dir("/").await.unwrap().count(), count);
        first = start.elapsed();
    }
    let total = start.elapsed();
    peer.abort();
    (first, total, requests.load(Ordering::Relaxed))
}

#[tokio::test]
#[ignore = "synthetic network latency matrix; run explicitly"]
async fn directory_latency_matrix() {
    println!("entries,rtt_ms,serial_first_ms,serial_total_ms,pipeline_first_ms,pipeline_total_ms,serial_requests,pipeline_requests");
    for count in [100, 10_000, 100_000] {
        for latency in [0, 50, 100] {
            let serial = measure(count, latency, None).await;
            let pipeline = measure(count, latency, Some(8)).await;
            println!(
                "{count},{latency},{},{},{},{},{},{}",
                serial.0.as_millis(),
                serial.1.as_millis(),
                pipeline.0.as_millis(),
                pipeline.1.as_millis(),
                serial.2,
                pipeline.2
            );
            if count >= 10_000 && latency >= 50 {
                assert!(
                    pipeline.1 < serial.1 / 2,
                    "pipeline must halve directory wait at network latency"
                );
                assert!(pipeline.0 < pipeline.1, "first batch precedes completion");
            }
        }
    }
}
