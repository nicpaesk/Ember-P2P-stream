use super::*;
use crate::{
    network::{
        ed2k::{hash::ed2k_hash_bytes, messages::PARTSIZE, multi_source::playback_peer::Peer},
        NetworkCommand, SearchMethod,
    },
    types::SearchResult,
};
use backend::{Backend, Location};
use catalog::Video;
use futures::future::BoxFuture;
use serde_json::Value;
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};
use tokio::{
    sync::{mpsc, watch},
    time::{sleep, timeout},
};

fn temp_dir() -> PathBuf {
    let base = std::env::temp_dir().join(format!("emberstream-{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&base).unwrap();
    base.canonicalize().unwrap()
}

#[test]
fn private_by_default_and_revocable() {
    let root = temp_dir();
    let mut cfg = Config::default();
    assert!(!cfg.enabled);
    cfg.enabled = true;
    let web = "127.0.0.1:4711".parse().unwrap();
    assert!(cfg.validate(web).is_err());
    cfg.public_url = "https://example.invalid".into();
    assert!(cfg.validate(web).is_ok());
    assert!(cfg.validate("0.0.0.0:4711".parse().unwrap()).is_err());
    assert!(cfg.validate("127.0.0.1:4712".parse().unwrap()).is_err());
    let first = key(&root, false).unwrap();
    assert_eq!(first.len(), 64);
    assert_eq!(first, key(&root, false).unwrap());
    assert_ne!(first, key(&root, true).unwrap());
    fs::remove_dir_all(root).unwrap();
}

fn hit(hash: u8, origin: &str, name: &str) -> SearchResult {
    serde_json::from_value(json!({
        "file":{"id":"a","name":name,"size":50000000,"hash":hex::encode([hash;16]),"path":"",
            "extension":"mp4","modified_at":0,"ember_file_hash":if origin=="Ember"{"12".repeat(32)}else{String::new()}},
        "peer_id":"p","peer_name":"Peer","file_type":"Video","availability":2,
        "source_addresses":["8.8.8.8:4662"],"result_origin":origin
    })).unwrap()
}

#[tokio::test]
async fn global_streams_each_leg_even_after_the_command_reply() {
    for legs in [
        vec!["Server", "KAD", "Ember"],
        vec!["KAD"],
        vec!["Ember"],
        vec!["UDP"],
        vec![],
    ] {
        let (tx, mut rx) = mpsc::channel(2);
        let expected = legs.len();
        let driver = tokio::spawn(async move {
            let Some(NetworkCommand::SearchFiles {
                method: SearchMethod::Global,
                request_id,
                batches: Some(sender),
                tx,
                ..
            }) = rx.recv().await
            else {
                panic!()
            };
            let _ = tx.send(vec![]);
            for (i, origin) in legs.iter().enumerate() {
                sender
                    .send(vec![hit(i as u8 + 1, origin, "Fixture.mp4")])
                    .await
                    .unwrap();
            }
            // One silent leg must not erase the others.
            assert!(
                matches!(rx.recv().await,Some(NetworkCommand::CancelSearch{request_id:id}) if id==request_id)
            );
        });
        let rows = backend::collect(&tx, "fixture", Duration::from_millis(100)).await;
        assert_eq!(backend::merge(rows, vec![]).len(), expected);
        driver.await.unwrap();
    }
}

#[test]
fn duplicate_origins_keep_both_hashes_sources_and_size() {
    let mut other = hit(1, "KAD", "Fixture.mp4");
    other.file.size += 1;
    let mut spam = hit(3, "Ember", "Spam.mp4");
    spam.is_spam = true;
    let results = backend::merge(
        vec![
            hit(1, "Server", "Fixture.mp4"),
            hit(1, "Ember", "Fixture.mp4"),
            other,
            spam,
            hit(2, "UDP", "../Bad.mp4"),
            hit(4, "Ember", "Test.exe.mp4"),
            hit(5, "KAD", "Trailer.mkv"),
        ],
        vec![],
    );
    assert_eq!(results.len(), 2);
    let merged = results.iter().find(|r| r.size == 50000000).unwrap();
    assert_eq!(merged.hash, [1; 16]);
    assert_eq!(merged.ember, "12".repeat(32));
    assert_eq!(merged.sources, vec!["8.8.8.8:4662"]);
    assert!(merged.origin.contains("Ember") && merged.origin.contains("Server"));
}

#[test]
fn newer_seek_outranks_refresh_of_an_older_request() {
    let hash = [22; 16];
    let first = priority::Lease::new(hash, 0, 2 * PARTSIZE);
    assert_eq!(priority::choose(&hash, 8, |p| p != 0), Some(1));
    let second = priority::Lease::new(hash, 4 * PARTSIZE, PARTSIZE);
    first.update(2 * PARTSIZE, true);
    assert_eq!(priority::choose(&hash, 8, |_| true), Some(4));
    assert_eq!(priority::choose(&hash, 8, |p| p == 2), Some(2));
    assert_eq!(priority::choose(&hash, 8, |p| p == 7), None);
    drop(second);
    assert_eq!(priority::cursor(&hash), Some(2));
    drop(first);
    assert_eq!(priority::cursor(&hash), None);
}

struct Fixture {
    video: Video,
    peer: Peer,
    roots: Vec<String>,
    final_path: Mutex<Option<PathBuf>>,
    starts: AtomicUsize,
    searches: AtomicUsize,
}

impl Backend for Fixture {
    fn search<'a>(&'a self, _: &'a str, _: Duration) -> BoxFuture<'a, Vec<Video>> {
        Box::pin(async move {
            self.searches.fetch_add(1, Ordering::Relaxed);
            sleep(Duration::from_millis(30)).await;
            let mut rows = vec![self.video.clone()];
            for (index, name) in [
                "Fixture.S09E17.mp4",
                "Fixture.9x17.mkv",
                "Fixture.S09E18.mp4",
                "Fixture.S09E170.mp4",
                "Fixture.S08E17.mp4",
                "Fixture.S09E17E18.mp4",
                "Fixture.S09E17.S09E18.mp4",
                "Fixture.9x17-9x18.mp4",
                "Fixture.2021.mp4",
                "Other.2020.mp4",
            ]
            .iter()
            .enumerate()
            {
                let mut other = self.video.clone();
                other.name = name.to_string();
                other.hash = [(index + 1) as u8; 16];
                rows.push(other);
            }
            rows
        })
    }

    fn admit<'a>(&'a self, v: &'a Video) -> BoxFuture<'a, Option<String>> {
        Box::pin(async move {
            assert_eq!(self.video.hash, v.hash);
            self.starts.fetch_add(1, Ordering::Relaxed);
            sleep(Duration::from_millis(30)).await;
            Some("fixture".into())
        })
    }

    fn locate<'a>(&'a self, _: &'a Video, id: &'a str) -> BoxFuture<'a, Location> {
        Box::pin(async move {
            assert_eq!(id, "fixture");
            if let Some(path) = self.final_path.lock().clone() {
                Location::Complete(path, self.roots.clone())
            } else {
                Location::Partial(self.peer.tracker.clone(), self.roots.clone())
            }
        })
    }
}

async fn wait_cursor(hash: [u8; 16], part: Option<usize>) {
    timeout(Duration::from_secs(2), async {
        while priority::cursor(&hash) != part {
            sleep(Duration::from_millis(10)).await
        }
    })
    .await
    .unwrap()
}

async fn json_at(client: &reqwest::Client, url: &str) -> Value {
    client
        .get(url)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

// Four independent silent H.264 fragments, each beginning with a keyframe.
// Parse the ISO BMFF box sizes instead of depending on encoder byte counts.
const PATTERN: &[u8] = include_bytes!("../../../tests/fixtures/pattern.mp4");

fn box_len(bytes: &[u8], kind: &[u8; 4]) -> usize {
    assert_eq!(&bytes[4..8], kind);
    let len = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
    assert!((8..=bytes.len()).contains(&len));
    len
}

fn pair_len(bytes: &[u8], first: &[u8; 4], second: &[u8; 4]) -> usize {
    let len = box_len(bytes, first);
    len + box_len(&bytes[len..], second)
}

fn media() -> Vec<u8> {
    // ISO BMFF free space separates the fragments. Moof-relative offsets
    // are invariant when a complete moof/mdat pair moves to another part.
    fn pad(data: &mut Vec<u8>, end: usize) {
        data.extend_from_slice(&((end - data.len()) as u32).to_be_bytes());
        data.extend_from_slice(b"free");
        data.extend((data.len()..end).map(|i| (i % 251 + 1) as u8));
    }
    let init = pair_len(PATTERN, b"ftyp", b"moov");
    let mut bytes = PATTERN[..init].to_vec();
    let mut rest = &PATTERN[init..];
    for part in 0..4 {
        if part > 0 {
            pad(&mut bytes, part * PARTSIZE as usize + 73);
        }
        let length = pair_len(rest, b"moof", b"mdat");
        bytes.extend_from_slice(&rest[..length]);
        rest = &rest[length..];
    }
    assert!(rest.is_empty());
    pad(&mut bytes, (PARTSIZE * 4 + 321) as usize);
    bytes
}

/// On a build host with FFmpeg compare all decoded pixels from both HTTP
/// responses with the corresponding seconds of the original test pattern.
fn check_fragments(dir: &FsPath, opening: &[u8], middle: &[u8]) {
    let init = pair_len(opening, b"ftyp", b"moov");
    let first = &opening[init..];
    let fragments = [first, middle].map(|data| {
        let len = pair_len(data, b"moof", b"mdat");
        [&opening[..init], &data[..len]].concat()
    });
    let Some(ffmpeg) = std::env::var_os("EMBERSTREAM_TEST_FFMPEG") else {
        return;
    };
    let decode = |data: &[u8]| {
        let path = dir.join("decode.mp4");
        fs::write(&path, data).unwrap();
        let output = std::process::Command::new(&ffmpeg)
            .args(["-v", "error", "-threads", "1", "-i"])
            .arg(path)
            .args([
                "-an",
                "-fps_mode",
                "passthrough",
                "-pix_fmt",
                "yuv420p",
                "-threads",
                "1",
                "-f",
                "rawvideo",
                "-",
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output.stdout
    };
    let reference = decode(PATTERN);
    let second = 128 * 72 * 3 / 2 * 8;
    assert_eq!(reference.len(), second * 4);
    for (fragment, index) in fragments.iter().zip([0, 2]) {
        let pixels = decode(fragment);
        assert!(pixels == reference[second * index..second * (index + 1)]);
        eprintln!("Verified 8 decoded frames from incomplete HTTP playback at second {index}");
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // serialize the process-wide approved-root registry
async fn real_http_verified_play_seek_retry_and_rename() {
    let _guard = crate::security::filesystem::test_registry_lock();
    let dir = temp_dir();
    let library = dir.join("media");
    let inner = library.join("inner");
    fs::create_dir_all(&inner).unwrap();
    let alias = inner.join("..");
    let roots = vec![
        library.to_string_lossy().to_string(),
        alias.to_string_lossy().to_string(),
    ];
    crate::security::filesystem::initialize_approved_roots(&dir, &roots).unwrap();
    let path = library.join("fixture.part");
    let bytes = media();
    let size = bytes.len() as u64;
    let video = Video::new(
        &ed2k_hash_bytes(&bytes),
        size,
        "Fixture.2020.1080p.mp4".into(),
        String::new(),
        vec![],
        1,
        "Ember".into(),
        String::new(),
        false,
    )
    .unwrap();
    let hash = video.hash;
    let peer = Peer::new(&bytes, path.clone(), roots.clone(), hash).await;
    let backend = Arc::new(Fixture {
        video,
        peer,
        roots,
        final_path: Default::default(),
        starts: Default::default(),
        searches: Default::default(),
    });
    let metadata = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metadata_url = format!("http://{}", metadata.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mock = tokio::spawn(async move {
        let routes = Router::new().route(
            "/meta/{kind}/{id}",
            get(move || async move {
                counter.fetch_add(1, Ordering::Relaxed);
                Json(json!({"meta":{"name":"Fixture","year":2020}}))
            }),
        );
        axum::serve(metadata, routes).await.unwrap();
    });
    let config = Config {
        enabled: true,
        public_url: "https://example.invalid".into(),
        metadata_url,
        wait_seconds: 3,
        ..Default::default()
    };
    let secret = token();
    let addon = Addon::new(config, secret.clone(), backend.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let root = format!("http://{}", listener.local_addr().unwrap());
    let (stop, rx) = watch::channel(false);
    let server = tokio::spawn(
        Server {
            listener,
            routes: router(addon.clone()),
        }
        .run(rx),
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(12))
        .build()
        .unwrap();
    for route in [
        "bad/manifest.json",
        "api/health",
        "api/emberstream",
        "play/forged",
        "bad/stream/movie/tt1234567.json",
    ] {
        assert_eq!(
            client
                .get(format!("{root}/{route}"))
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
    }
    let base = format!("{root}/{secret}");
    let manifest = client
        .get(format!("{base}/manifest.json"))
        .send()
        .await
        .unwrap();
    assert_eq!(manifest.headers()["access-control-allow-origin"], "*");
    let manifest = manifest.json::<Value>().await.unwrap();
    assert_eq!(manifest["id"], "io.github.nicpaesk.emberstream");
    assert_eq!(manifest["name"], "EmberStream");
    let catalog = json_at(
        &client,
        &format!("{base}/catalog/movie/ember/search=Fixture%202020.json"),
    )
    .await;
    let id = catalog["metas"][0]["id"].as_str().unwrap();
    assert_eq!(
        json_at(&client, &format!("{base}/meta/movie/{id}.json")).await["meta"]["id"],
        id
    );
    assert_eq!(
        json_at(&client, &format!("{base}/stream/movie/{id}.json")).await["streams"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let url = format!("{base}/stream/movie/tt1234567.json");
    let (movie, other) = tokio::join!(json_at(&client, &url), json_at(&client, &url));
    assert_eq!(movie, other);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(backend.searches.load(Ordering::Relaxed), 2);
    assert_eq!(movie["streams"].as_array().unwrap().len(), 1);
    let series = json_at(
        &client,
        &format!("{base}/stream/series/tt0898266%3A9%3A17.json"),
    )
    .await;
    assert_eq!(series["streams"].as_array().unwrap().len(), 2);
    assert_eq!(movie["streams"][0]["behaviorHints"]["notWebReady"], false);
    assert!(series["streams"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v["behaviorHints"]["notWebReady"] == true));
    let external = movie["streams"][0]["url"].as_str().unwrap();
    assert!(!external.contains(&secret));
    assert!(external.starts_with("https://example.invalid/play/"));
    let play = external.replace("https://example.invalid", &root);
    let get = |range: &str| client.get(&play).header("Range", range).send();
    let head = client
        .head(&play)
        .header("Range", "bytes=-99")
        .send()
        .await
        .unwrap();
    assert_eq!(head.status(), 206);
    assert_eq!(head.headers()["content-length"], "99");
    assert_eq!(head.headers()["content-type"], "video/mp4");
    assert_eq!(
        client
            .request(Method::OPTIONS, &play)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    let out = get("bytes=9999999999-").await.unwrap();
    assert_eq!(out.status(), 416);
    assert_eq!(out.headers()["content-range"], format!("bytes */{size}"));
    assert_eq!(get("bytes=0-4,9-20").await.unwrap().status(), 400);
    assert_eq!(backend.starts.load(Ordering::Relaxed), 0);

    let peer = &backend.peer;
    assert_eq!(peer.next().await, 1);
    let first = tokio::spawn(get("bytes=0-32767"));
    let retry = tokio::spawn(get("bytes=0-32767"));
    wait_cursor(hash, Some(0)).await;
    assert_eq!(peer.next().await, 0);
    peer.deliver(0, &bytes).await;
    let mut opening = Vec::new();
    for response in [first, retry] {
        let r = response.await.unwrap().unwrap();
        assert_eq!(r.status(), 206);
        assert_eq!(
            r.headers()["content-range"],
            format!("bytes 0-32767/{size}")
        );
        opening = r.bytes().await.unwrap().to_vec();
        assert_eq!(opening, &bytes[..32768]);
    }
    assert_eq!(backend.starts.load(Ordering::Relaxed), 1);
    assert_eq!(
        peer.tracker.read().await.verified_parts(),
        [true, false, false, false, false]
    );

    // Open-ended, across a hole. Headers and opening bytes must arrive now.
    let mut open = get("bytes=0-").await.unwrap();
    assert_eq!(open.status(), 206);
    let first_chunk = open.chunk().await.unwrap().unwrap();
    assert_eq!(first_chunk, &bytes[..first_chunk.len()]);
    drop(open);
    wait_cursor(hash, None).await;

    let mid = (PARTSIZE * 2 + 73) as usize;
    let seek = tokio::spawn(get(&format!("bytes={mid}-{}", mid + 9999)));
    wait_cursor(hash, Some(2)).await;
    assert_eq!(
        peer.next().await,
        2,
        "seek must beat unrelated rarest part 1"
    );
    assert!(!seek.is_finished());
    peer.write(2, &bytes).await;
    assert!(peer.tracker.read().await.is_part_complete(2));
    assert!(!peer.tracker.read().await.is_part_verified(2));
    sleep(Duration::from_millis(220)).await;
    assert!(
        !seek.is_finished(),
        "fully written bytes still require verification"
    );
    peer.verify().await;
    let received_mid = seek.await.unwrap().unwrap().bytes().await.unwrap();
    assert_eq!(received_mid, &bytes[mid..mid + 10000]);
    check_fragments(&dir, &opening, &received_mid);
    assert!(!peer.tracker.read().await.all_complete());
    assert_eq!(
        get("bytes=48-111").await.unwrap().bytes().await.unwrap(),
        &bytes[48..112]
    );

    // A preallocated full-size file with a missing tail cannot yield zeros.
    let unavailable = get("bytes=-32").await.unwrap();
    assert_eq!(unavailable.status(), 503);
    assert_eq!(unavailable.headers()["retry-after"], "2");
    wait_cursor(hash, None).await;
    let tail = tokio::spawn(get("bytes=-32"));
    wait_cursor(hash, Some(4)).await;
    assert_eq!(peer.next().await, 4);
    peer.deliver(4, &bytes).await;
    assert_eq!(
        tail.await.unwrap().unwrap().bytes().await.unwrap(),
        &bytes[bytes.len() - 32..]
    );

    let boundary = PARTSIZE as usize;
    // After 206 headers the only safe retry signal is a short body.
    let mut stalled = get(&format!("bytes={}-{}", boundary - 100, boundary + 99))
        .await
        .unwrap();
    assert_eq!(stalled.status(), 206);
    assert_eq!(
        stalled.chunk().await.unwrap().unwrap(),
        &bytes[boundary - 100..boundary]
    );
    assert!(stalled.bytes().await.is_err());
    wait_cursor(hash, None).await;
    let mut cross = get(&format!("bytes={}-{}", boundary - 100, boundary + 99))
        .await
        .unwrap();
    let mut received = cross.chunk().await.unwrap().unwrap().to_vec();
    assert_eq!(received, &bytes[boundary - 100..boundary]);
    peer.deliver(3, &bytes).await;
    peer.deliver(1, &bytes).await;
    assert!(peer.tracker.read().await.all_complete());
    let finished = library.join("Fixture (2).mp4");
    fs::rename(&path, &finished).unwrap();
    *backend.final_path.lock() = Some(finished.clone());
    received.extend_from_slice(&cross.bytes().await.unwrap());
    assert_eq!(received, &bytes[boundary - 100..boundary + 100]);
    let all = client.get(&play).send().await.unwrap();
    assert_eq!(all.status(), 200);
    assert_eq!(all.headers()["accept-ranges"], "bytes");
    assert_eq!(all.bytes().await.unwrap(), bytes);
    assert_eq!(backend.starts.load(Ordering::Relaxed), 1);
    // The configured root itself can resolve to the library under a different name.
    *backend.final_path.lock() = Some(alias.join("Fixture (2).mp4"));
    let aliased = get("bytes=0-31").await.unwrap();
    assert_eq!(aliased.status(), 206);
    assert_eq!(aliased.bytes().await.unwrap(), &bytes[..32]);
    #[cfg(unix)]
    {
        let escape = library.join("link.mp4");
        std::os::unix::fs::symlink(finished, &escape).unwrap();
        *backend.final_path.lock() = Some(escape);
        assert_eq!(get("bytes=0-1").await.unwrap().status(), 503);
    }
    let issued = play.rsplit('/').next().unwrap();
    addon.tickets.lock().get_mut(issued).unwrap().issued -= Duration::from_secs(86401);
    assert_eq!(get("bytes=0-1").await.unwrap().status(), 404);
    stop.send(true).unwrap();
    server.await.unwrap();
    mock.abort();
    drop(addon);
    drop(backend);
    fs::remove_dir_all(dir).unwrap();
}
