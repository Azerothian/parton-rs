//! The in-memory store (`Store::memory`), in plain `cargo test`: the cases
//! of tests/store.rs (which stays, against RustFS) with presigned URLs
//! resolved by `Store::resolve_presigned`.

use std::time::Duration;

use futures::StreamExt;
use parton_files::{FilesSlice, GetOptions, PutOptions, S3Error, Store};

fn hdr(k: &str, v: &str) -> (String, String) {
    (k.to_string(), v.to_string())
}

#[tokio::test]
async fn presigns_lists_streams_and_deletes_by_prefix() {
    let fake = parton_clock::FakeClock::frozen_now();
    let store = Store::memory().clock(fake.clock());
    assert!(store.is_memory());
    store.ensure_bucket().await.unwrap();
    store.check_bucket().await.unwrap();
    let root = "store-test";
    let a = format!("{root}/a/");
    for (k, body) in [
        (format!("{a}1.txt"), b"one".to_vec()),
        (format!("{a}2.txt"), b"two!".to_vec()),
        (format!("{root}/b/1.txt"), b"other".to_vec()),
        (format!("{root}/a-sibling.txt"), Vec::new()),
    ] {
        store.put(&k, "text/plain", body).await.unwrap();
    }

    // list by prefix
    let listed = store.list(&a).await.unwrap();
    let keys: Vec<&str> = listed.iter().map(|o| o.key.as_str()).collect();
    assert_eq!(keys, [format!("{a}1.txt"), format!("{a}2.txt")]);
    assert_eq!(listed[1].size, 4);
    assert!(listed[1].etag.is_some() && listed[1].last_modified.is_some());
    assert_eq!(store.list(root).await.unwrap().len(), 4);

    // streamed get: a large object arrives in chunks
    let big: Vec<u8> = (0..3 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    let big_key = format!("{root}/big.bin");
    store
        .put(&big_key, "application/octet-stream", big.clone())
        .await
        .unwrap();
    let mut s = store.get_stream(&big_key).await.unwrap().unwrap();
    assert_eq!(s.content_length, Some(big.len() as u64));
    assert_eq!(s.content_type.as_deref(), Some("application/octet-stream"));
    let (mut chunks, mut got) = (0, Vec::new());
    while let Some(c) = s.stream.next().await {
        chunks += 1;
        got.extend_from_slice(&c.unwrap());
    }
    assert!(chunks > 1, "streamed in {chunks} chunk(s)");
    assert!(got == big);
    assert!(store
        .get_stream(&format!("{root}/missing"))
        .await
        .unwrap()
        .is_none());

    // get answers like S3: the body and its headers, or NoSuchKey
    let r = store.get(&format!("{a}2.txt")).await.unwrap();
    assert_eq!(r.headers()["content-type"], "text/plain");
    assert_eq!(r.content_length(), Some(4));
    assert_eq!(r.bytes().await.unwrap().as_ref(), b"two!");
    let e = store.get("nope").await.unwrap_err().to_string();
    assert!(e.contains("404 Not Found (NoSuchKey"), "{e}");
    store.delete("nope").await.unwrap();

    // presigned GET with response overrides
    let p = store
        .presign_get(
            &format!("{a}1.txt"),
            Duration::from_secs(60),
            &GetOptions {
                content_disposition: Some("attachment; filename=\"one.txt\"".into()),
                content_type: Some("application/x-test".into()),
            },
        )
        .unwrap();
    let r = store
        .resolve_presigned("GET", &p.url, &[], Vec::new())
        .unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(
        r.header("content-disposition"),
        Some("attachment; filename=\"one.txt\"")
    );
    assert_eq!(r.header("content-type"), Some("application/x-test"));
    assert_eq!(r.body.as_ref(), b"one");
    // tampering with the overrides breaks the signature
    let forged = p.url.replace("one.txt", "evil.txt");
    assert_ne!(forged, p.url);
    let r = store
        .resolve_presigned("GET", &forged, &[], Vec::new())
        .unwrap();
    assert_eq!(r.status, 403);
    assert_eq!(
        S3Error::parse(r.status, std::str::from_utf8(&r.body).unwrap())
            .code
            .as_deref(),
        Some("SignatureDoesNotMatch")
    );
    // so does tampering with the signature itself, or the key
    let last = p.url.chars().last().unwrap();
    let flipped = format!(
        "{}{}",
        &p.url[..p.url.len() - 1],
        if last == '0' { '1' } else { '0' }
    );
    assert_eq!(
        store
            .resolve_presigned("GET", &flipped, &[], Vec::new())
            .unwrap()
            .status,
        403
    );
    let other_key = p.url.replace("/a/1.txt", "/a/2.txt");
    assert_ne!(other_key, p.url);
    assert_eq!(
        store
            .resolve_presigned("GET", &other_key, &[], Vec::new())
            .unwrap()
            .status,
        403
    );
    // another method, and another store's URL, are refused
    assert_eq!(
        store
            .resolve_presigned("PUT", &p.url, &[], b"x".to_vec())
            .unwrap()
            .status,
        403
    );
    assert_eq!(
        Store::memory()
            .resolve_presigned("GET", &p.url, &[], Vec::new())
            .unwrap()
            .status,
        403
    );
    // a missing object is a 404
    let p404 = store
        .presign_get("gone", Duration::from_secs(60), &GetOptions::default())
        .unwrap();
    assert_eq!(
        store
            .resolve_presigned("GET", &p404.url, &[], Vec::new())
            .unwrap()
            .status,
        404
    );
    // stable presigning: the same URL within a time bucket
    // (presigned URL expiry is covered deterministically in
    // `presigned_urls_expire_on_the_stores_clock` via FakeClock)
    let stable = store
        .presign_get_stable(&format!("{a}1.txt"), &GetOptions::default())
        .unwrap();
    assert_eq!(
        stable,
        store
            .presign_get_stable(&format!("{a}1.txt"), &GetOptions::default())
            .unwrap()
    );
    let r = store
        .resolve_presigned("GET", &stable.url, &[], Vec::new())
        .unwrap();
    assert_eq!(r.status, 200, "a URL signed at the bucket's start works");
    assert_eq!(r.body.as_ref(), b"one");
    let now = fake.clock().unix_secs();
    let old = store
        .presign_get_stable_at(&format!("{a}1.txt"), &GetOptions::default(), now - 14 * 60)
        .unwrap();
    assert_eq!(
        store
            .resolve_presigned("GET", &old.url, &[], Vec::new())
            .unwrap()
            .status,
        200
    );
    let gone = store
        .presign_get_stable_at(&format!("{a}1.txt"), &GetOptions::default(), now - 2 * 3600)
        .unwrap();
    assert_eq!(
        store
            .resolve_presigned("GET", &gone.url, &[], Vec::new())
            .unwrap()
            .status,
        403
    );

    // presigned PUT: the signed headers must be sent as signed
    let up_key = format!("{root}/up/photo.jpg");
    let p = store
        .presign_put(
            &up_key,
            Duration::from_secs(60),
            &PutOptions {
                content_type: Some("image/jpeg".into()),
                content_disposition: None,
            },
        )
        .unwrap();
    assert_eq!(
        p.headers,
        [("content-type".to_string(), "image/jpeg".to_string())]
    );
    let wrong = store
        .resolve_presigned(
            "PUT",
            &p.url,
            &[hdr("content-type", "text/html")],
            b"x".to_vec(),
        )
        .unwrap();
    assert_eq!(wrong.status, 403, "a different content type is refused");
    let missing = store
        .resolve_presigned("PUT", &p.url, &[], b"x".to_vec())
        .unwrap();
    assert_eq!(missing.status, 403, "the signed header is required");
    assert!(store.get_stream(&up_key).await.unwrap().is_none());
    let ok = store
        .resolve_presigned("PUT", &p.url, &p.headers, b"jpeg bytes".to_vec())
        .unwrap();
    assert_eq!(ok.status, 200);
    let s = store.get_stream(&up_key).await.unwrap().unwrap();
    assert_eq!(s.content_type.as_deref(), Some("image/jpeg"));
    assert_eq!(s.collect().await.unwrap(), b"jpeg bytes");

    // expiry bounds and header values, checked as for S3
    assert!(store
        .presign_get(
            "x",
            Duration::from_secs(8 * 24 * 3600),
            &GetOptions::default()
        )
        .is_err());
    assert!(store
        .presign_put("x", Duration::ZERO, &PutOptions::default())
        .is_err());
    assert!(store
        .presign_get(
            "x",
            Duration::from_secs(60),
            &GetOptions {
                content_disposition: Some("a\r\nx-evil: 1".into()),
                content_type: None,
            }
        )
        .is_err());

    // delete by prefix: only under it
    assert_eq!(store.delete_prefix(&a).await.unwrap(), 2);
    assert!(store.list(&a).await.unwrap().is_empty());
    assert!(store
        .get_stream(&format!("{root}/a-sibling.txt"))
        .await
        .unwrap()
        .is_some());
    assert!(store.delete_prefix("").await.is_err(), "the whole bucket");
    assert_eq!(store.delete_prefix(&format!("{root}/")).await.unwrap(), 4);
    assert!(store.list(root).await.unwrap().is_empty());
}

/// Presigned URLs expire on the store's clock: good up to their expiry
/// second, refused one second after it (as S3), with no sleeping. A clone made
/// before the clock was set follows it.
#[tokio::test]
async fn presigned_urls_expire_on_the_stores_clock() {
    let fake = parton_clock::FakeClock::frozen_now();
    let store = Store::memory().clock(fake.clock());
    let reader = store.clone();
    store
        .put("a.txt", "text/plain", b"hello".to_vec())
        .await
        .unwrap();
    let get = store
        .presign_get("a.txt", Duration::from_secs(60), &GetOptions::default())
        .unwrap();
    assert_eq!(get.expires_at, fake.clock().unix_secs() + 60);
    let put = store
        .presign_put("b.txt", Duration::from_secs(60), &PutOptions::default())
        .unwrap();
    let status = |method: &str, url: &str| {
        reader
            .resolve_presigned(method, url, &[], b"x".to_vec())
            .unwrap()
            .status
    };

    fake.travel(Duration::from_secs(60));
    assert_eq!(status("GET", &get.url), 200, "at its expiry");
    assert_eq!(status("PUT", &put.url), 200);
    fake.travel(Duration::from_secs(1));
    assert_eq!(status("GET", &get.url), 403, "one second after it");
    assert_eq!(status("PUT", &put.url), 403);
    fake.travel(Duration::from_secs(3600));
    assert_eq!(status("GET", &get.url), 403);

    // a stable URL lasts its bucket's expiry from the bucket's start
    let stable = store
        .presign_get_stable("a.txt", &GetOptions::default())
        .unwrap();
    let left = stable.expires_at - fake.clock().unix_secs();
    fake.travel(Duration::from_secs(left));
    assert_eq!(status("GET", &stable.url), 200);
    fake.travel(Duration::from_secs(1));
    assert_eq!(status("GET", &stable.url), 403);
}

#[tokio::test]
async fn keys_with_odd_characters_round_trip_through_presigned_urls() {
    let store = Store::memory();
    let key = "files/a b/ü?&#%.txt";
    store.put(key, "text/plain", b"odd".to_vec()).await.unwrap();
    let p = store
        .presign_get(key, Duration::from_secs(60), &GetOptions::default())
        .unwrap();
    let r = store
        .resolve_presigned("GET", &p.url, &[], Vec::new())
        .unwrap();
    assert_eq!((r.status, r.body.as_ref()), (200, &b"odd"[..]));
}

#[tokio::test]
async fn clones_share_objects_and_each_store_is_its_own() {
    let a = Store::memory();
    let a2 = a.clone();
    let b = Store::memory();
    a.put("k", "text/plain", b"v".to_vec()).await.unwrap();
    assert!(a2.get_stream("k").await.unwrap().is_some());
    assert!(b.get_stream("k").await.unwrap().is_none());
    assert!(b.list("").await.unwrap().is_empty());
}

#[tokio::test]
async fn an_s3_store_does_not_resolve_presigned_urls_and_the_slice_takes_a_memory_store() {
    let s3 = Store::new(&parton_files::S3Config {
        endpoint: "http://127.0.0.1:9".into(),
        bucket: "b".into(),
        access_key: "k".into(),
        secret_key: "s".into(),
        region: "us-east-1".into(),
        public_endpoint: None,
        timeouts: Default::default(),
    })
    .unwrap();
    assert!(!s3.is_memory());
    assert!(s3
        .resolve_presigned("GET", "memory://x/y", &[], Vec::new())
        .is_err());

    // the slice serves from the store it was given, ready before INITIALIZE
    let store = Store::memory();
    let slice = FilesSlice::with_store(store.clone());
    store.put("k", "text/plain", b"v".to_vec()).await.unwrap();
    let got = slice.store().unwrap();
    assert!(got.is_memory());
    assert_eq!(
        got.get_stream("k")
            .await
            .unwrap()
            .unwrap()
            .collect()
            .await
            .unwrap(),
        b"v"
    );
    assert!(FilesSlice::memory().store().unwrap().is_memory());
}

/// The `bucket` readiness check: a memory store answers, a store nothing
/// listens for does not, a slice whose store is made at `INITIALIZE` has
/// none before; left out with `readiness_check(false)`. (Loaded only: the
/// database is never connected.)
#[tokio::test]
async fn the_bucket_readiness_check() {
    use parton_sea_orm::SeaOrmSlice;
    use sandwich::{Jam, Probe};
    let config = parton_files::S3Config {
        endpoint: "http://127.0.0.1:9".into(),
        bucket: "b".into(),
        access_key: "k".into(),
        secret_key: "s".into(),
        region: "us-east-1".into(),
        public_endpoint: None,
        timeouts: Default::default(),
    };
    let bucket = |files: FilesSlice| async move {
        let (loaf, report) = Jam::new("t")
            .with_env("PARTON_ENV", "testing")
            .slice(SeaOrmSlice::from_url("postgres://127.0.0.1:1/none"))
            .slice(files)
            .load()
            .await
            .unwrap();
        assert!(report.failures.is_empty(), "{:?}", report.failures);
        assert!(loaf.check_names(Probe::Liveness).is_empty());
        loaf.readiness()
            .await
            .checks
            .into_iter()
            .find(|c| c.name == parton_files::READINESS_CHECK)
            .map(|c| c.result)
    };
    assert_eq!(bucket(FilesSlice::memory()).await, Some(Ok(())));
    let unreachable = bucket(FilesSlice::with_store(Store::new(&config).unwrap()))
        .await
        .unwrap()
        .unwrap_err();
    // refused at once, or (a port that drops packets) bounded
    assert!(
        unreachable.contains("cannot reach") || unreachable.contains("did not answer within"),
        "{unreachable}"
    );
    assert!(!unreachable.contains(" s ") && !unreachable.contains("secret"));
    let not_made = bucket(FilesSlice::new(config)).await.unwrap().unwrap_err();
    assert!(not_made.contains("no object store"), "{not_made}");
    assert_eq!(
        bucket(FilesSlice::memory().readiness_check(false)).await,
        None
    );
}
