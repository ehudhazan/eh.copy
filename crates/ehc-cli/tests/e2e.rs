use std::process::Command;

fn ehcopy_bin() -> &'static str {
    env!("CARGO_BIN_EXE_ehcopy")
}

#[test]
fn test_cli_standalone_copy_sync_verify_and_json() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    let state = tmp.path().join("state");
    std::fs::create_dir_all(&src).unwrap();

    for i in 0..50 {
        std::fs::write(
            src.join(format!("file_{}.txt", i)),
            format!("eh.Copy E2E payload {}\n", i).repeat(20),
        )
        .unwrap();
    }

    let out = Command::new(ehcopy_bin())
        .args([
            "copy",
            src.to_str().unwrap(),
            dst.to_str().unwrap(),
            "--verify",
            "--preserve-meta",
            "--state",
            state.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("failed to execute ehcopy");

    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let last_line = stdout.lines().last().expect("expected NDJSON output");
    let val: serde_json::Value = serde_json::from_str(last_line).expect("valid JSON");
    assert_eq!(val["finished"], true);
    assert_eq!(val["completed_files"], 50);

    // Second pass with --sync should skip all 50 unchanged files
    let out2 = Command::new(ehcopy_bin())
        .args([
            "copy",
            src.to_str().unwrap(),
            dst.to_str().unwrap(),
            "--sync",
            "--state",
            state.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("failed to execute ehcopy --sync");
    assert!(out2.status.success());
    let stdout2 = String::from_utf8_lossy(&out2.stdout);
    let last2: serde_json::Value = serde_json::from_str(stdout2.lines().last().unwrap()).unwrap();
    assert_eq!(last2["skipped_unchanged_files"], 50);

    // Inspect checkpoint.redb via `ehcopy checkpoint --json`
    let out3 = Command::new(ehcopy_bin())
        .args([
            "checkpoint",
            "--state",
            state.to_str().unwrap(),
            "--json",
            "--summary",
        ])
        .output()
        .expect("failed to execute ehcopy checkpoint");
    assert!(out3.status.success());
    let cp_val: serde_json::Value =
        serde_json::from_str(String::from_utf8_lossy(&out3.stdout).trim()).unwrap();
    assert_eq!(cp_val["total_files"], 50);
}

#[test]
fn test_cli_batch_run_with_quotes_and_spaces() {
    let tmp = tempfile::tempdir().unwrap();
    let s1 = tmp.path().join("dir with spaces");
    let d1 = tmp.path().join("out with spaces");
    let s2 = tmp.path().join("plain.txt");
    let d2 = tmp.path().join("plain_copy.txt");
    let state = tmp.path().join("state");
    let batch_file = tmp.path().join("jobs.txt");

    std::fs::create_dir_all(&s1).unwrap();
    std::fs::write(s1.join("a.txt"), b"hello spaced").unwrap();
    std::fs::write(&s2, b"hello plain").unwrap();

    let batch_content = format!(
        "# batch comment\n\"{}\" \"{}\"\n{} {}\n",
        s1.display(),
        d1.display(),
        s2.display(),
        d2.display()
    );
    std::fs::write(&batch_file, batch_content).unwrap();

    let out = Command::new(ehcopy_bin())
        .args([
            "run",
            "--batch",
            batch_file.to_str().unwrap(),
            "--verify",
            "--state",
            state.to_str().unwrap(),
            "--no-tui",
        ])
        .output()
        .expect("failed to execute ehcopy run --batch");

    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(std::fs::read(d1.join("a.txt")).unwrap(), b"hello spaced");
    assert_eq!(std::fs::read(&d2).unwrap(), b"hello plain");
}

#[test]
fn test_cli_help_outputs_for_all_subcommands() {
    for args in [
        vec!["--help"],
        vec!["copy", "--help"],
        vec!["serve", "--help"],
        vec!["run", "--help"],
        vec!["attach", "--help"],
        vec!["checkpoint", "--help"],
    ] {
        let out = Command::new(ehcopy_bin())
            .args(&args)
            .output()
            .expect("failed to run --help");
        assert!(out.status.success(), "help failed for {:?}", args);
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains("EXAMPLES:"),
            "missing EXAMPLES in {:?}",
            args
        );
    }
}

#[test]
fn test_cli_copy_to_s3_endpoint_with_json() {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let uploaded: Arc<Mutex<Vec<(String, Vec<u8>)>>> = Arc::new(Mutex::new(Vec::new()));
    let uploaded_bg = Arc::clone(&uploaded);

    std::thread::spawn(move || {
        while let Ok((mut stream, _)) = listener.accept() {
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let header_end;
            loop {
                let n = stream.read(&mut tmp).unwrap_or(0);
                if n == 0 {
                    return;
                }
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    header_end = pos + 4;
                    break;
                }
            }
            let head = String::from_utf8_lossy(&buf[..header_end - 4]).to_string();
            let first = head.lines().next().unwrap_or("");
            let path = first.split_whitespace().nth(1).unwrap_or("").to_string();
            let cl: usize = head
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse().ok())?
                })
                .unwrap_or(0);
            let mut body = buf[header_end..].to_vec();
            while body.len() < cl {
                let n = stream.read(&mut tmp).unwrap_or(0);
                if n == 0 {
                    break;
                }
                body.extend_from_slice(&tmp[..n]);
            }
            body.truncate(cl);
            uploaded_bg.lock().unwrap().push((path, body));
            let resp = "HTTP/1.1 200 OK\r\nETag: \"mock-etag\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("sample.txt");
    let state = tmp.path().join("state");
    std::fs::write(&src, b"hello from ehcopy cli to s3").unwrap();

    let out = Command::new(ehcopy_bin())
        .env("AWS_ACCESS_KEY_ID", "TESTKEY")
        .env("AWS_SECRET_ACCESS_KEY", "TESTSECRET")
        .args([
            "copy",
            src.to_str().unwrap(),
            "s3://demo-bucket/prefix/sample.txt",
            "--s3-endpoint",
            &format!("http://{}", addr),
            "--s3-region",
            "us-east-1",
            "--verify",
            "--preserve-meta",
            "--state",
            state.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("failed to execute ehcopy copy to s3");

    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let last: serde_json::Value =
        serde_json::from_str(stdout.lines().last().expect("expected JSON")).unwrap();
    assert_eq!(last["finished"], true);
    assert_eq!(last["role"], "S3");
    assert_eq!(last["mode"], "S3");
    assert_eq!(last["completed_files"], 1);

    {
        let objs = uploaded.lock().unwrap();
        assert_eq!(objs.len(), 1);
        assert_eq!(objs[0].0, "/demo-bucket/prefix/sample.txt");
        assert_eq!(objs[0].1, b"hello from ehcopy cli to s3");
    }

    // Also test `--s3-amz-apikey` with no AWS_* env vars
    let out_api = Command::new(ehcopy_bin())
        .env_remove("AWS_ACCESS_KEY_ID")
        .env_remove("AWS_SECRET_ACCESS_KEY")
        .args([
            "copy",
            src.to_str().unwrap(),
            "s3://demo-bucket/prefix/apikey.txt",
            "--s3-endpoint",
            &format!("http://{}", addr),
            "--s3-amz-apikey",
            "cli-api-key-42",
            "--state",
            tmp.path().join("state2").to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("failed to execute ehcopy copy with --s3-amz-apikey");
    assert!(
        out_api.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out_api.stderr)
    );
    let objs = uploaded.lock().unwrap();
    assert_eq!(objs.len(), 2);
    assert_eq!(objs[1].0, "/demo-bucket/prefix/apikey.txt");
}
