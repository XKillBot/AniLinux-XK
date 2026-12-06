use anilinux::{downloader, fallback::{self, AttemptError, Failure}, models::{Server, Sources}, resolver::{Media, MediaKind}};
use std::{sync::{Arc, Mutex}, io::{Read, Write}, net::TcpListener};
use tokio_util::sync::CancellationToken;

fn server(name: &str, url: &str) -> Server { Server { server: name.into(), url: url.into() } }

#[test]
fn mp4upload_first_and_language_and_category_preserved() {
    let mut sources = Sources::default();
    sources.embeds.insert("SUB".into(), vec![server("HLS", "https://example.org/a"), server("VOE", "https://example.org/b")]);
    sources.downloads.insert("SUB".into(), vec![server("Mega", "https://example.org/c"), server("mp4upload", "https://example.org/d"), server("duplicate", "https://example.org/a")]);
    sources.embeds.insert("DUB".into(), vec![server("other language", "https://example.org/e")]);
    let names = |download| sources.candidates("SUB", download).iter().map(|s| s.server.clone()).collect::<Vec<_>>();
    assert_eq!(names(false), ["mp4upload", "HLS", "VOE", "Mega"]);
    assert_eq!(names(true), ["mp4upload", "Mega", "duplicate", "VOE"]);
    assert_eq!(sources.candidates("DUB", false).len(), 1);
    assert!(sources.candidates("NO", false).is_empty());
}

#[tokio::test]
async fn retry_stop_exhaustion_and_cancellation() {
    let servers = vec![server("first", "https://a.example/"), server("second", "https://b.example/"), server("third", "https://c.example/")];
    let seen = Arc::new(Mutex::new(Vec::new()));
    let cancel = CancellationToken::new();
    let result = fallback::try_servers(servers.clone(), &cancel, |s| {
        seen.lock().unwrap().push(s.server.clone());
        async move { if s.server == "second" { Ok(42) } else { Err(AttemptError::Retry("failed")) } }
    }).await;
    assert_eq!(result, Ok(42));
    assert_eq!(*seen.lock().unwrap(), ["first", "second"]);
    let result: Result<(), _> = fallback::try_servers(servers.clone(), &cancel, |_| async { Err(AttemptError::Retry("failed")) }).await;
    assert_eq!(result, Err(Failure::Exhausted));
    let result: Result<(), _> = fallback::try_servers(servers.clone(), &cancel, |_| async { Err(AttemptError::Stop("local error")) }).await;
    assert_eq!(result, Err(Failure::Stopped("local error")));
    cancel.cancel();
    let result: Result<(), _> = fallback::try_servers(servers, &cancel, |_| async { Ok::<_, AttemptError<&str>>(()) }).await;
    assert_eq!(result, Err(Failure::Cancelled));
}

fn http(body: &'static [u8], content_type: &'static str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/video.mp4", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let _ = stream.read(&mut [0; 4096]);
            let _ = write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
            let _ = stream.write_all(body);
        }
    });
    url
}

#[tokio::test]
async fn download_failure_removes_partial_and_tries_next_server() {
    let bad = http(b"<html>error</html>", "text/html");
    let good = http(b"\0\0\0\x18ftypmp42video", "video/mp4");
    let servers = vec![server("MP4Upload", &bad), server("backup", &good)];
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("episode.mp4");
    let cancel = CancellationToken::new();
    let result = fallback::try_servers(servers, &cancel, |s| {
        let path = path.clone();
        let cancel = cancel.clone();
        async move {
            let media = Media { url: s.url, referer: "https://example.org".into(), headers: Default::default(), kind: MediaKind::Direct };
            downloader::run(media, &path, cancel, |_| {}).await.map_err(AttemptError::Retry)
        }
    }).await;
    assert!(result.is_ok());
    assert_eq!(std::fs::read(&path).unwrap(), b"\0\0\0\x18ftypmp42video");
    assert!(!path.with_extension("part").exists());
}
