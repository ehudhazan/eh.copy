//! Lightweight pure-Rust S3 HTTP client (HEAD, PUT, Multipart Upload) with SigV4 & retries.

use crate::config::{S3Auth, S3ClientConfig};
use crate::sigv4::{aws_uri_encode, sha256_hex, sign_request};
use crate::S3Error;
use chrono::Utc;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, Method};
use std::time::Duration;

const MAX_RETRIES: u32 = 4;

/// Metadata returned by `HEAD /{key}`.
#[derive(Debug, Clone, Default)]
pub struct HeadObjectInfo {
    pub content_length: u64,
    pub etag: Option<String>,
    pub meta_mtime_secs: Option<i64>,
    pub meta_blake3: Option<String>,
}

/// Pure-Rust S3 HTTP API client backed by `reqwest` (`rustls` + `ring`).
#[derive(Clone)]
pub struct S3Client {
    http: Client,
    pub config: S3ClientConfig,
}

impl S3Client {
    pub fn new(config: S3ClientConfig) -> Result<Self, S3Error> {
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(32)
            .build()?;
        Ok(Self { http, config })
    }

    /// Build `(full_url, host_header, canonical_uri)` for an S3 object operation.
    pub fn build_endpoint_url(
        &self,
        bucket: &str,
        key: &str,
        query_params: &[(String, String)],
    ) -> Result<(String, String, String), S3Error> {
        let trimmed_key = key.trim_start_matches('/');
        let encoded_key = aws_uri_encode(trimmed_key, false);

        let (scheme, authority, base_path) = if let Some(ref ep) = self.config.endpoint {
            let (scheme, rest) = if let Some(r) = ep.strip_prefix("https://") {
                ("https", r)
            } else if let Some(r) = ep.strip_prefix("http://") {
                ("http", r)
            } else {
                ("https", ep.as_str())
            };
            let (auth, bp) = match rest.find('/') {
                Some(idx) => (&rest[..idx], rest[idx..].trim_end_matches('/')),
                None => (rest, ""),
            };
            if auth.is_empty() {
                return Err(S3Error::Config(format!("invalid S3 endpoint URL: {}", ep)));
            }
            (scheme.to_string(), auth.to_string(), bp.to_string())
        } else {
            (
                "https".to_string(),
                format!("s3.{}.amazonaws.com", self.config.region),
                String::new(),
            )
        };

        let (host, canonical_uri) = if self.config.path_style {
            let encoded_bucket = aws_uri_encode(bucket, true);
            let uri = if encoded_key.is_empty() {
                format!("{}/{}", base_path, encoded_bucket)
            } else {
                format!("{}/{}/{}", base_path, encoded_bucket, encoded_key)
            };
            (authority, uri)
        } else {
            let vhost = format!("{}.{}", bucket, authority);
            let uri = if encoded_key.is_empty() {
                format!("{}/", base_path)
            } else {
                format!("{}/{}", base_path, encoded_key)
            };
            (vhost, uri)
        };

        let canonical_uri = if canonical_uri.starts_with('/') {
            canonical_uri
        } else {
            format!("/{}", canonical_uri)
        };

        let mut url = format!("{}://{}{}", scheme, host, canonical_uri);
        if !query_params.is_empty() {
            let mut sorted: Vec<(String, String)> = query_params
                .iter()
                .map(|(k, v)| (aws_uri_encode(k, true), aws_uri_encode(v, true)))
                .collect();
            sorted.sort();
            let qs: String = sorted
                .iter()
                .map(|(k, v)| {
                    if v.is_empty() {
                        format!("{}=", k)
                    } else {
                        format!("{}={}", k, v)
                    }
                })
                .collect::<Vec<_>>()
                .join("&");
            url.push('?');
            url.push_str(&qs);
        }

        Ok((url, host, canonical_uri))
    }

    async fn send_signed(
        &self,
        method: Method,
        bucket: &str,
        key: &str,
        query_params: &[(String, String)],
        extra_headers: &[(String, String)],
        body: Vec<u8>,
    ) -> Result<(u16, HeaderMap, Vec<u8>), S3Error> {
        let payload_hash = match self.config.auth {
            S3Auth::SigV4 { .. } => Some(sha256_hex(&body)),
            S3Auth::AmzApiKey(_) | S3Auth::AmzAppKey { .. } => None,
        };
        let (url, host, canonical_uri) = self.build_endpoint_url(bucket, key, query_params)?;

        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let mut hdrs = HeaderMap::new();
            match &self.config.auth {
                S3Auth::SigV4 {
                    access_key_id,
                    secret_access_key,
                    session_token,
                } => {
                    let signed = sign_request(
                        method.as_str(),
                        &host,
                        &canonical_uri,
                        query_params,
                        extra_headers,
                        payload_hash.as_deref().unwrap_or_default(),
                        access_key_id,
                        secret_access_key,
                        session_token.as_deref(),
                        &self.config.region,
                        Utc::now(),
                    );
                    hdrs.insert(
                        HeaderName::from_static("x-amz-date"),
                        HeaderValue::from_str(&signed.amz_date)
                            .map_err(|e| S3Error::Config(e.to_string()))?,
                    );
                    hdrs.insert(
                        HeaderName::from_static("x-amz-content-sha256"),
                        HeaderValue::from_str(&signed.content_sha256)
                            .map_err(|e| S3Error::Config(e.to_string()))?,
                    );
                    hdrs.insert(
                        HeaderName::from_static("authorization"),
                        HeaderValue::from_str(&signed.authorization)
                            .map_err(|e| S3Error::Config(e.to_string()))?,
                    );
                    if let Some(tok) = session_token {
                        hdrs.insert(
                            HeaderName::from_static("x-amz-security-token"),
                            HeaderValue::from_str(tok)
                                .map_err(|e| S3Error::Config(e.to_string()))?,
                        );
                    }
                }
                S3Auth::AmzApiKey(api_key) => {
                    hdrs.insert(
                        HeaderName::from_static("amz-apikey"),
                        HeaderValue::from_str(api_key)
                            .map_err(|e| S3Error::Config(e.to_string()))?,
                    );
                }
                S3Auth::AmzAppKey {
                    app_key,
                    app_key_secret,
                } => {
                    hdrs.insert(
                        HeaderName::from_static("amz-app-key"),
                        HeaderValue::from_str(app_key)
                            .map_err(|e| S3Error::Config(e.to_string()))?,
                    );
                    hdrs.insert(
                        HeaderName::from_static("amz-app-key-secret"),
                        HeaderValue::from_str(app_key_secret)
                            .map_err(|e| S3Error::Config(e.to_string()))?,
                    );
                }
            }
            for (k, v) in extra_headers {
                let name = HeaderName::from_bytes(k.as_bytes())
                    .map_err(|e| S3Error::Config(format!("invalid header {}: {}", k, e)))?;
                let val = HeaderValue::from_str(v)
                    .map_err(|e| S3Error::Config(format!("invalid header value for {}: {}", k, e)))?;
                hdrs.insert(name, val);
            }

            let resp_res = self
                .http
                .request(method.clone(), &url)
                .headers(hdrs)
                .body(body.clone())
                .send()
                .await;

            match resp_res {
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    let resp_headers = resp.headers().clone();
                    let resp_bytes = resp.bytes().await.map(|b| b.to_vec()).unwrap_or_default();

                    if (200..300).contains(&status) || (method == Method::HEAD && status == 404) {
                        return Ok((status, resp_headers, resp_bytes));
                    }

                    let body_text = String::from_utf8_lossy(&resp_bytes);
                    let code = extract_xml_tag(&body_text, "Code")
                        .unwrap_or_else(|| format!("HTTP_{}", status));
                    let message = extract_xml_tag(&body_text, "Message").unwrap_or_else(|| {
                        if body_text.trim().is_empty() {
                            format!("HTTP {}", status)
                        } else {
                            body_text.chars().take(200).collect()
                        }
                    });
                    let err = S3Error::Api {
                        status,
                        code,
                        message,
                    };

                    if err.is_retryable() && attempt < MAX_RETRIES {
                        let backoff_ms = 200u64 * (1u64 << (attempt - 1));
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }
                    return Err(err);
                }
                Err(e) => {
                    let err = S3Error::Http(e);
                    if err.is_retryable() && attempt < MAX_RETRIES {
                        let backoff_ms = 200u64 * (1u64 << (attempt - 1));
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        continue;
                    }
                    return Err(err);
                }
            }
        }
    }

    /// `HEAD /{key}` — returns `Ok(None)` if object does not exist (HTTP 404).
    pub async fn head_object(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<Option<HeadObjectInfo>, S3Error> {
        let (status, headers, _) = self
            .send_signed(Method::HEAD, bucket, key, &[], &[], Vec::new())
            .await?;

        if status == 404 {
            return Ok(None);
        }

        let content_length = headers
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);

        let etag = headers
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim_matches('"').to_string());

        let meta_mtime_secs = headers
            .get("x-amz-meta-mtime")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<i64>().ok());

        let meta_blake3 = headers
            .get("x-amz-meta-ehcopy-blake3")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());

        Ok(Some(HeadObjectInfo {
            content_length,
            etag,
            meta_mtime_secs,
            meta_blake3,
        }))
    }

    /// Single-shot `PUT /{key}` for objects up to `part_size`.
    pub async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        body: Vec<u8>,
        extra_headers: &[(String, String)],
    ) -> Result<Option<String>, S3Error> {
        let (_, headers, _) = self
            .send_signed(Method::PUT, bucket, key, &[], extra_headers, body)
            .await?;
        let etag = headers
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim_matches('"').to_string());
        Ok(etag)
    }

    /// `POST /{key}?uploads=` — initiate a multipart upload and return its `UploadId`.
    pub async fn create_multipart_upload(
        &self,
        bucket: &str,
        key: &str,
        extra_headers: &[(String, String)],
    ) -> Result<String, S3Error> {
        let query = vec![("uploads".to_string(), String::new())];
        let (_, _, body) = self
            .send_signed(Method::POST, bucket, key, &query, extra_headers, Vec::new())
            .await?;
        let xml = String::from_utf8_lossy(&body);
        extract_xml_tag(&xml, "UploadId")
            .ok_or_else(|| S3Error::Xml(format!("missing <UploadId> in response: {}", xml)))
    }

    /// `PUT /{key}?partNumber={n}&uploadId={id}` — upload a single part and return its `ETag`.
    pub async fn upload_part(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        part_number: u32,
        body: Vec<u8>,
    ) -> Result<String, S3Error> {
        let query = vec![
            ("partNumber".to_string(), part_number.to_string()),
            ("uploadId".to_string(), upload_id.to_string()),
        ];
        let (_, headers, _) = self
            .send_signed(Method::PUT, bucket, key, &query, &[], body)
            .await?;
        let etag = headers
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim_matches('"').to_string())
            .unwrap_or_default();
        Ok(etag)
    }

    /// `POST /{key}?uploadId={id}` — finalize a multipart upload.
    pub async fn complete_multipart_upload(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        parts: &[(u32, String)],
    ) -> Result<(), S3Error> {
        let mut sorted = parts.to_vec();
        sorted.sort_by_key(|(num, _)| *num);

        let mut xml = String::from("<CompleteMultipartUpload>");
        for (num, etag) in sorted {
            xml.push_str("<Part><PartNumber>");
            xml.push_str(&num.to_string());
            xml.push_str("</PartNumber><ETag>\"");
            xml.push_str(&escape_xml(etag.trim_matches('"')));
            xml.push_str("\"</ETag></Part>");
        }
        xml.push_str("</CompleteMultipartUpload>");

        let query = vec![("uploadId".to_string(), upload_id.to_string())];
        let headers = vec![("content-type".to_string(), "application/xml".to_string())];
        self.send_signed(
            Method::POST,
            bucket,
            key,
            &query,
            &headers,
            xml.into_bytes(),
        )
        .await?;
        Ok(())
    }

    /// `DELETE /{key}?uploadId={id}` — abort an in-progress multipart upload.
    pub async fn abort_multipart_upload(
        &self,
        bucket: &str,
        key: &str,
        upload_id: &str,
    ) -> Result<(), S3Error> {
        let query = vec![("uploadId".to_string(), upload_id.to_string())];
        let _ = self
            .send_signed(Method::DELETE, bucket, key, &query, &[], Vec::new())
            .await?;
        Ok(())
    }
}

pub fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)?;
    Some(xml[start..start + end].trim().to_string())
}

fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_xml_tag() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<InitiateMultipartUploadResult>
  <Bucket>my-bucket</Bucket>
  <Key>dir/file.bin</Key>
  <UploadId>abc-123-xyz</UploadId>
</InitiateMultipartUploadResult>"#;
        assert_eq!(
            extract_xml_tag(xml, "UploadId").as_deref(),
            Some("abc-123-xyz")
        );
        assert_eq!(extract_xml_tag(xml, "Missing"), None);
    }

    #[test]
    fn test_build_endpoint_urls() {
        let cfg = S3ClientConfig {
            region: "eu-west-1".to_string(),
            endpoint: None,
            path_style: false,
            auth: S3Auth::SigV4 {
                access_key_id: "k".to_string(),
                secret_access_key: "s".to_string(),
                session_token: None,
            },
            storage_class: None,
            part_size: 8 * 1024 * 1024,
        };
        let client = S3Client::new(cfg).unwrap();
        let (url, host, uri) = client
            .build_endpoint_url("my-bucket", "a/b c.txt", &[])
            .unwrap();
        assert_eq!(
            url,
            "https://my-bucket.s3.eu-west-1.amazonaws.com/a/b%20c.txt"
        );
        assert_eq!(host, "my-bucket.s3.eu-west-1.amazonaws.com");
        assert_eq!(uri, "/a/b%20c.txt");

        let cfg_minio = S3ClientConfig {
            region: "us-east-1".to_string(),
            endpoint: Some("http://127.0.0.1:9000".to_string()),
            path_style: true,
            auth: S3Auth::SigV4 {
                access_key_id: "k".to_string(),
                secret_access_key: "s".to_string(),
                session_token: None,
            },
            storage_class: None,
            part_size: 8 * 1024 * 1024,
        };
        let minio = S3Client::new(cfg_minio).unwrap();
        let (url, host, uri) = minio
            .build_endpoint_url("my-bucket", "a/b.bin", &[("uploads".into(), String::new())])
            .unwrap();
        assert_eq!(url, "http://127.0.0.1:9000/my-bucket/a/b.bin?uploads=");
        assert_eq!(host, "127.0.0.1:9000");
        assert_eq!(uri, "/my-bucket/a/b.bin");
    }
}
