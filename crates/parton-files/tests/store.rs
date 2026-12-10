//! The object store against RustFS (`test-support/spicedb-stack.sh -p
//! parton-files`): presigned GET / PUT, list and delete by prefix, streamed
//! GET, bucket errors (a missing bucket, refused credentials). Skipped
//! without `S3_*`.

use std::time::Duration;

use futures::StreamExt;
use parton_files::{BucketErrorKind, GetOptions, PutOptions, S3Config, Store};

fn store() -> Option<Store> {
    if std::env::var("S3_ENDPOINT")
        .ok()
        .filter(|v| !v.is_empty())
        .is_none()
    {
        eprintln!("skipped: needs S3_*");
        return None;
    }
    Some(Store::new(&S3Config::from_env().unwrap()).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn presigns_lists_streams_and_deletes_by_prefix() {
    let Some(store) = store() else {
        return;
    };
    // the bucket may still be starting
    let mut tries = 0;
    while let Err(e) = store.ensure_bucket().await {
        tries += 1;
        assert!(tries < 40, "bucket: {e}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = format!("store-test-{nanos:x}");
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
    assert_eq!(store.list(&root).await.unwrap().len(), 4);

    // streamed get: a large object arrives in chunks, never as one buffer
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

    let http = reqwest::Client::new();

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
    let r = http.get(&p.url).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(
        r.headers()["content-disposition"],
        "attachment; filename=\"one.txt\""
    );
    assert_eq!(r.headers()["content-type"], "application/x-test");
    assert_eq!(r.bytes().await.unwrap().as_ref(), b"one");
    // tampering with the overrides breaks the signature
    let forged = p.url.replace("one.txt", "evil.txt");
    assert_eq!(http.get(&forged).send().await.unwrap().status(), 403);
    // stable presigning: the same URL within a time bucket (signed at its
    // start, in the past), and S3 takes it; retry once if the first pair
    // happened to straddle a 15-minute bucket boundary. (Expiry rejection by
    // S3 is verified immediately below with `presign_get_stable_at`.)
    let mut stable = store
        .presign_get_stable(&format!("{a}1.txt"), &GetOptions::default())
        .unwrap();
    let again = store
        .presign_get_stable(&format!("{a}1.txt"), &GetOptions::default())
        .unwrap();
    if stable != again {
        stable = again;
        assert_eq!(
            stable,
            store
                .presign_get_stable(&format!("{a}1.txt"), &GetOptions::default())
                .unwrap()
        );
    }
    let r = http.get(&stable.url).send().await.unwrap();
    assert_eq!(r.status(), 200, "a URL signed at the bucket's start works");
    assert_eq!(r.bytes().await.unwrap().as_ref(), b"one");
    // one signed 14 minutes ago (late in its bucket) still works
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let old = store
        .presign_get_stable_at(&format!("{a}1.txt"), &GetOptions::default(), now - 14 * 60)
        .unwrap();
    assert_eq!(http.get(&old.url).send().await.unwrap().status(), 200);
    // and one whose expiry has passed does not
    let gone = store
        .presign_get_stable_at(&format!("{a}1.txt"), &GetOptions::default(), now - 2 * 3600)
        .unwrap();
    assert_eq!(http.get(&gone.url).send().await.unwrap().status(), 403);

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
    let wrong = http
        .put(&p.url)
        .header("content-type", "text/html")
        .body("x")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong.status(), 403, "a different content type is refused");
    let mut req = http.put(&p.url).body(b"jpeg bytes".to_vec());
    for (k, v) in &p.headers {
        req = req.header(k, v);
    }
    assert_eq!(req.send().await.unwrap().status(), 200);
    let s = store.get_stream(&up_key).await.unwrap().unwrap();
    assert_eq!(s.content_type.as_deref(), Some("image/jpeg"));
    assert_eq!(s.collect().await.unwrap(), b"jpeg bytes");

    // expiry bounds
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
    assert!(store.list(&root).await.unwrap().is_empty());
}

/// A missing bucket and refused credentials are errors naming S3's code,
/// never "no such object"; only a missing key is. `check_bucket` says which.
#[tokio::test(flavor = "multi_thread")]
async fn bucket_errors_are_never_a_missing_object() {
    let Some(store) = store() else {
        return;
    };
    let mut tries = 0;
    while let Err(e) = store.ensure_bucket().await {
        tries += 1;
        assert!(tries < 40, "bucket: {e}");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    store.check_bucket().await.unwrap();
    // a missing key: missing
    assert!(store
        .get_stream("bucket-errors/missing")
        .await
        .unwrap()
        .is_none());
    store.delete("bucket-errors/missing").await.unwrap();

    // a missing bucket
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let mut config = S3Config::from_env().unwrap();
    config.bucket = format!("parton-missing-{nanos:x}");
    let missing = Store::new(&config).unwrap();
    let e = missing.check_bucket().await.unwrap_err().to_string();
    assert!(
        e.contains(&format!("the bucket `{}` does not exist", config.bucket))
            && e.contains("NoSuchBucket"),
        "{e}"
    );
    assert_eq!(
        missing.probe_bucket().await.unwrap_err().kind,
        BucketErrorKind::Missing
    );
    let Err(e) = missing.get_stream("a").await else {
        panic!("a missing bucket is not a missing object");
    };
    assert!(e.to_string().contains("NoSuchBucket"), "{e}");
    let e = missing.get("a").await.unwrap_err().to_string();
    assert!(e.contains("NoSuchBucket"), "{e}");
    let e = missing.delete("a").await.unwrap_err().to_string();
    assert!(e.contains("NoSuchBucket"), "{e}");

    // wrong credentials
    let mut config = S3Config::from_env().unwrap();
    config.secret_key = format!("{}-wrong", config.secret_key);
    let refused = Store::new(&config).unwrap();
    let e = refused.check_bucket().await.unwrap_err().to_string();
    assert!(
        e.contains("refused these credentials") && e.contains("403 Forbidden ("),
        "{e}"
    );
    assert_eq!(
        refused.probe_bucket().await.unwrap_err().kind,
        BucketErrorKind::Denied
    );
    let Err(e) = refused.get_stream("bucket-errors/missing").await else {
        panic!("refused credentials are not a missing object");
    };
    assert!(e.to_string().contains("403 Forbidden ("), "{e}");
    assert!(refused.delete("bucket-errors/missing").await.is_err());
}
