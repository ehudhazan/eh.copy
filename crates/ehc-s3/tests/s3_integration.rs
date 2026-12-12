//! Integration tests for `ehc-s3` against an in-process mock S3 HTTP server.

use ehc_core::batch::BatchPair;
use ehc_core::types::{CopyOptions, OperatingMode, ResourceLimits};
use ehc_governor::ResourceGovernor;
use ehc_s3::{S3Auth, S3Client, S3ClientConfig, S3UploadEngine};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
struct StoredObject {
    body: Vec<u8>,
    headers: HashMap<String, String>,
    etag: String,
}

#[derive(Default)]
struct MockS3State {
    objects: HashMap<String, StoredObject>,
    /// upload_id -> (path, headers, parts: part_num -> body)
    multiparts: HashMap<String, (String, HashMap<String, String>, HashMap<u32, Vec<u8>>)>,
    next_upload_id: u64,
    put_count: u64,
    head_count: u64,
    mpu_complete_count: u64,
    saw_auth_header: bool,
}

async fn start_mock_s3() -> (SocketAddr, Arc<Mutex<MockS3State>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(Mutex::new(MockS3State::default()));
    let state_bg = Arc::clone(&state);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let st = Arc::clone(&state_bg);
            tokio::spawn(async move {
                loop {
                    let Some((method, target, headers, body)) = read_http_request(&mut stream).await
                    else {
                        break;
                    };

                    let (path, query) = match target.split_once('?') {
                        Some((p, q)) => (p.to_string(), q.to_string()),
                        None => (target, String::new()),
                    };
                    let query_map = parse_query(&query);

                    let (status, resp_headers, resp_body) = {
                        let mut s = st.lock().unwrap();
                        if headers
                            .get("authorization")
                            .map(|a| a.starts_with("AWS4-HMAC-SHA256 "))
                            .unwrap_or(false)
                        {
                            s.saw_auth_header = true;
                        }

                        match method.as_str() {
                            "HEAD" => {
                                s.head_count += 1;
                                if let Some(obj) = s.objects.get(&path) {
                                    let mut rh = vec![
                                        ("Content-Length".to_string(), obj.body.len().to_string()),
                                        ("ETag".to_string(), format!("\"{}\"", obj.etag)),
                                    ];
                                    for (k, v) in &obj.headers {
                                        if k.starts_with("x-amz-meta-") {
                                            rh.push((k.clone(), v.clone()));
                                        }
                                    }
                                    ("200 OK", rh, Vec::new())
                                } else {
                                    ("404 Not Found", vec![], Vec::new())
                                }
                            }
                            "POST" if query_map.contains_key("uploads") => {
                                s.next_upload_id += 1;
                                let uid = format!("upload-{}", s.next_upload_id);
                                s.multiparts
                                    .insert(uid.clone(), (path.clone(), headers.clone(), HashMap::new()));
                                let xml = format!(
                                    "<InitiateMultipartUploadResult><UploadId>{}</UploadId></InitiateMultipartUploadResult>",
                                    uid
                                );
                                (
                                    "200 OK",
                                    vec![("Content-Type".to_string(), "application/xml".to_string())],
                                    xml.into_bytes(),
                                )
                            }
                            "POST" if query_map.contains_key("uploadId") => {
                                let uid = query_map.get("uploadId").cloned().unwrap_or_default();
                                if let Some((obj_path, obj_hdrs, parts)) = s.multiparts.remove(&uid)
                                {
                                    let mut nums: Vec<u32> = parts.keys().copied().collect();
                                    nums.sort();
                                    let mut full = Vec::new();
                                    for n in nums {
                                        full.extend_from_slice(&parts[&n]);
                                    }
                                    let etag = format!("mpu-{}-{}", uid, full.len());
                                    s.objects.insert(
                                        obj_path,
                                        StoredObject {
                                            body: full,
                                            headers: obj_hdrs,
                                            etag: etag.clone(),
                                        },
                                    );
                                    s.mpu_complete_count += 1;
                                    let xml = format!(
                                        "<CompleteMultipartUploadResult><ETag>\"{}\"</ETag></CompleteMultipartUploadResult>",
                                        etag
                                    );
                                    (
                                        "200 OK",
                                        vec![(
                                            "Content-Type".to_string(),
                                            "application/xml".to_string(),
                                        )],
                                        xml.into_bytes(),
                                    )
                                } else {
                                    ("404 Not Found", vec![], Vec::new())
                                }
                            }
                            "PUT" if query_map.contains_key("uploadId") => {
                                let uid = query_map.get("uploadId").cloned().unwrap_or_default();
                                let pnum: u32 = query_map
                                    .get("partNumber")
                                    .and_then(|v| v.parse().ok())
                                    .unwrap_or(1);
                                if let Some((_, _, parts)) = s.multiparts.get_mut(&uid) {
                                    let etag = format!("part-{}-{}", pnum, body.len());
                                    parts.insert(pnum, body);
                                    (
                                        "200 OK",
                                        vec![("ETag".to_string(), format!("\"{}\"", etag))],
                                        Vec::new(),
                                    )
                                } else {
                                    ("404 Not Found", vec![], Vec::new())
                                }
                            }
                            "PUT" => {
                                s.put_count += 1;
                                let etag = format!("etag-{}", body.len());
                                s.objects.insert(
                                    path,
                                    StoredObject {
                                        body,
                                        headers,
                                        etag: etag.clone(),
                                    },
                                );
                                (
                                    "200 OK",
                                    vec![("ETag".to_string(), format!("\"{}\"", etag))],
                                    Vec::new(),
                                )
                            }
                            "DELETE" if query_map.contains_key("uploadId") => {
                                let uid = query_map.get("uploadId").cloned().unwrap_or_default();
                                s.multiparts.remove(&uid);
                                ("204 No Content", vec![], Vec::new())
                            }
                            _ => ("400 Bad Request", vec![], Vec::new()),
                        }
                    };

                    let mut resp = format!("HTTP/1.1 {}\r\n", status);
                    let mut has_cl = false;
                    for (k, v) in &resp_headers {
                        if k.eq_ignore_ascii_case("content-length") {
                            has_cl = true;
                        }
                        resp.push_str(&format!("{}: {}\r\n", k, v));
                    }
                    if !has_cl {
                        resp.push_str(&format!("Content-Length: {}\r\n", resp_body.len()));
                    }
                    resp.push_str("Connection: close\r\n\r\n");

                    if stream.write_all(resp.as_bytes()).await.is_err() {
                        break;
                    }
                    if !resp_body.is_empty() && stream.write_all(&resp_body).await.is_err() {
                        break;
                    }
                    break;
                }
            });
        }
    });

    (addr, state)
}

async fn read_http_request(
    stream: &mut tokio::net::TcpStream,
) -> Option<(String, String, HashMap<String, String>, Vec<u8>)> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    let header_end;
    loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
    }

    let head_str = String::from_utf8_lossy(&buf[..header_end - 4]);
    let mut lines = head_str.split("\r\n");
    let req_line = lines.next()?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();

    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    let content_length: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_length);

    Some((method, target, headers, body))
}

fn parse_query(q: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    if q.is_empty() {
        return map;
    }
    for pair in q.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            map.insert(k.to_string(), v.to_string());
        } else {
            map.insert(pair.to_string(), String::new());
        }
    }
    map
}

fn test_s3_client(addr: SocketAddr, part_size: usize) -> S3Client {
    let cfg = S3ClientConfig {
        region: "us-east-1".to_string(),
        endpoint: Some(format!("http://{}", addr)),
        path_style: true,
        auth: S3Auth::SigV4 {
            access_key_id: "TESTACCESSKEY".to_string(),
            secret_access_key: "TESTSECRETKEY".to_string(),
            session_token: None,
        },
        storage_class: Some("STANDARD_IA".to_string()),
        part_size,
    };
    S3Client::new(cfg).unwrap()
}

#[tokio::test]
async fn test_s3_dir_upload_sync_verify_preserve_meta_and_resume() {
    let (addr, state) = start_mock_s3().await;
    let tmp = tempfile::tempdir().unwrap();
    let src_dir = tmp.path().join("src");
    let sub_dir = src_dir.join("nested");
    std::fs::create_dir_all(&sub_dir).unwrap();
    std::fs::write(src_dir.join("hello.txt"), b"hello s3 world").unwrap();
    std::fs::write(sub_dir.join("data.bin"), vec![42u8; 4096]).unwrap();

    let state_dir = tmp.path().join("state");
    let gov = ResourceGovernor::new(ResourceLimits::default(), None, 2 * 1024 * 1024);
    let opts = CopyOptions {
        sync: true,
        verify: true,
        preserve_meta: true,
        resume: false,
        ..CopyOptions::default()
    };

    // 1. Initial upload
    let engine = S3UploadEngine::new(
        test_s3_client(addr, 5 * 1024 * 1024),
        Arc::clone(&gov),
        opts.clone(),
        state_dir.clone(),
        None,
    );
    let report = engine
        .copy_single(&src_dir, "s3://my-bucket/backups/run1")
        .await
        .unwrap();
    assert_eq!(report.files_uploaded, 2);
    assert_eq!(report.files_skipped_unchanged, 0);
    assert!(report.issues.is_empty());

    {
        let st = state.lock().unwrap();
        assert!(st.saw_auth_header);
        let obj1 = st.objects.get("/my-bucket/backups/run1/hello.txt").unwrap();
        assert_eq!(obj1.body, b"hello s3 world");
        assert_eq!(
            obj1.headers.get("x-amz-storage-class").map(String::as_str),
            Some("STANDARD_IA")
        );
        assert!(obj1.headers.contains_key("x-amz-meta-mtime"));
        assert!(obj1.headers.contains_key("x-amz-meta-ehcopy-blake3"));

        let obj2 = st
            .objects
            .get("/my-bucket/backups/run1/nested/data.bin")
            .unwrap();
        assert_eq!(obj2.body, vec![42u8; 4096]);
    }

    // 2. Second run with --sync (without --resume): should HEAD and skip both unchanged files
    let put_before = state.lock().unwrap().put_count;
    let engine2 = S3UploadEngine::new(
        test_s3_client(addr, 5 * 1024 * 1024),
        Arc::clone(&gov),
        opts.clone(),
        tmp.path().join("state2"),
        None,
    );
    let report2 = engine2
        .copy_single(&src_dir, "s3://my-bucket/backups/run1")
        .await
        .unwrap();
    assert_eq!(report2.files_uploaded, 0);
    assert_eq!(report2.files_skipped_unchanged, 2);
    assert_eq!(state.lock().unwrap().put_count, put_before);

    // 3. Third run with --resume using original state_dir: skips via checkpoint.redb without even calling HEAD
    let head_before = state.lock().unwrap().head_count;
    let opts_resume = CopyOptions {
        resume: true,
        ..opts
    };
    let engine3 = S3UploadEngine::new(
        test_s3_client(addr, 5 * 1024 * 1024),
        Arc::clone(&gov),
        opts_resume,
        state_dir,
        None,
    );
    let report3 = engine3
        .copy_single(&src_dir, "s3://my-bucket/backups/run1")
        .await
        .unwrap();
    assert_eq!(report3.files_uploaded, 0);
    assert_eq!(report3.files_skipped_resumed, 2);
    assert_eq!(state.lock().unwrap().head_count, head_before);
}

#[tokio::test]
async fn test_s3_multipart_upload_large_file() {
    let (addr, state) = start_mock_s3().await;
    let tmp = tempfile::tempdir().unwrap();
    let big_file = tmp.path().join("big.bin");

    // 6.5 MiB file with 5 MiB part size -> 2 parts via Multipart Upload
    let mut payload = vec![0u8; 6 * 1024 * 1024 + 512 * 1024];
    for (i, b) in payload.iter_mut().enumerate() {
        *b = (i % 251) as u8;
    }
    std::fs::write(&big_file, &payload).unwrap();

    let gov = ResourceGovernor::new(ResourceLimits::default(), None, 2 * 1024 * 1024);
    let engine = S3UploadEngine::new(
        test_s3_client(addr, 5 * 1024 * 1024),
        gov,
        CopyOptions::default(),
        tmp.path().join("state"),
        None,
    );

    let report = engine
        .copy_single(&big_file, "s3://my-bucket/archive/big.bin")
        .await
        .unwrap();
    assert_eq!(report.files_uploaded, 1);
    assert_eq!(report.bytes_uploaded, payload.len() as u64);
    assert!(report.issues.is_empty());

    let st = state.lock().unwrap();
    assert_eq!(st.mpu_complete_count, 1);
    let stored = st.objects.get("/my-bucket/archive/big.bin").unwrap();
    assert_eq!(stored.body, payload);
}

#[tokio::test]
async fn test_s3_batch_pairs() {
    let (addr, state) = start_mock_s3().await;
    let tmp = tempfile::tempdir().unwrap();
    let f1 = tmp.path().join("a.txt");
    let f2 = tmp.path().join("b.txt");
    std::fs::write(&f1, b"file-a").unwrap();
    std::fs::write(&f2, b"file-b").unwrap();

    let pairs = vec![
        BatchPair {
            line_number: 1,
            src: f1.to_string_lossy().to_string(),
            dst: "s3://bucket1/exact/a.txt".to_string(),
        },
        BatchPair {
            line_number: 2,
            src: f2.to_string_lossy().to_string(),
            dst: "s3://bucket2/folder/".to_string(),
        },
    ];

    let gov = ResourceGovernor::new(ResourceLimits::default(), None, 2 * 1024 * 1024);
    let engine = S3UploadEngine::new(
        test_s3_client(addr, 5 * 1024 * 1024),
        gov,
        CopyOptions::default(),
        tmp.path().join("state"),
        None,
    );
    let report = engine
        .run_pairs(OperatingMode::Batch, &pairs, Vec::new())
        .await
        .unwrap();
    assert_eq!(report.files_uploaded, 2);
    assert!(report.issues.is_empty());

    let st = state.lock().unwrap();
    assert_eq!(st.objects["/bucket1/exact/a.txt"].body, b"file-a");
    assert_eq!(st.objects["/bucket2/folder/b.txt"].body, b"file-b");
}

#[tokio::test]
async fn test_s3_amz_apikey_and_app_key_header_auth() {
    let (addr, state) = start_mock_s3().await;
    let tmp = tempfile::tempdir().unwrap();
    let f1 = tmp.path().join("api.txt");
    let f2 = tmp.path().join("app.txt");
    std::fs::write(&f1, b"payload-apikey").unwrap();
    std::fs::write(&f2, b"payload-appkey").unwrap();

    let gov = ResourceGovernor::new(ResourceLimits::default(), None, 2 * 1024 * 1024);

    // 1. amz-apikey auth
    let client_apikey = S3Client::new(S3ClientConfig {
        region: "us-east-1".to_string(),
        endpoint: Some(format!("http://{}", addr)),
        path_style: true,
        auth: S3Auth::AmzApiKey("secret-api-key-999".to_string()),
        storage_class: None,
        part_size: 5 * 1024 * 1024,
    })
    .unwrap();

    let engine1 = S3UploadEngine::new(
        client_apikey,
        Arc::clone(&gov),
        CopyOptions::default(),
        tmp.path().join("state1"),
        None,
    );
    let rep1 = engine1
        .copy_single(&f1, "s3://gw-bucket/api.txt")
        .await
        .unwrap();
    assert_eq!(rep1.files_uploaded, 1);

    // 2. amz-app-key + amz-app-key-secret auth
    let client_appkey = S3Client::new(S3ClientConfig {
        region: "us-east-1".to_string(),
        endpoint: Some(format!("http://{}", addr)),
        path_style: true,
        auth: S3Auth::AmzAppKey {
            app_key: "my-app-key".to_string(),
            app_key_secret: "my-app-secret".to_string(),
        },
        storage_class: None,
        part_size: 5 * 1024 * 1024,
    })
    .unwrap();

    let engine2 = S3UploadEngine::new(
        client_appkey,
        gov,
        CopyOptions::default(),
        tmp.path().join("state2"),
        None,
    );
    let rep2 = engine2
        .copy_single(&f2, "s3://gw-bucket/app.txt")
        .await
        .unwrap();
    assert_eq!(rep2.files_uploaded, 1);

    let st = state.lock().unwrap();
    assert!(!st.saw_auth_header, "SigV4 Authorization header must not be sent");

    let obj_api = &st.objects["/gw-bucket/api.txt"];
    assert_eq!(obj_api.body, b"payload-apikey");
    assert_eq!(
        obj_api.headers.get("amz-apikey").map(String::as_str),
        Some("secret-api-key-999")
    );
    assert!(!obj_api.headers.contains_key("authorization"));

    let obj_app = &st.objects["/gw-bucket/app.txt"];
    assert_eq!(obj_app.body, b"payload-appkey");
    assert_eq!(
        obj_app.headers.get("amz-app-key").map(String::as_str),
        Some("my-app-key")
    );
    assert_eq!(
        obj_app.headers.get("amz-app-key-secret").map(String::as_str),
        Some("my-app-secret")
    );
    assert!(!obj_app.headers.contains_key("authorization"));
}
