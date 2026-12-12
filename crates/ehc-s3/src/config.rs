use crate::S3Error;
use ehc_core::config::S3FileConfig;
use ehc_core::types::parse_byte_size;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// Minimum multipart part size allowed by S3 (5 MiB).
pub const MIN_PART_SIZE: usize = 5 * 1024 * 1024;
/// Default multipart part size (8 MiB).
pub const DEFAULT_PART_SIZE: usize = 8 * 1024 * 1024;
/// Maximum multipart part size allowed by S3 (5 GiB).
pub const MAX_PART_SIZE: usize = 5 * 1024 * 1024 * 1024;

/// CLI flags that override environment, TOML config, and `~/.aws/*` files.
#[derive(Debug, Clone, Default)]
pub struct S3CliOverrides {
    pub region: Option<String>,
    pub endpoint: Option<String>,
    pub profile: Option<String>,
    pub path_style: bool,
    pub storage_class: Option<String>,
    pub part_size: Option<String>,
    pub amz_apikey: Option<String>,
    pub amz_app_key: Option<String>,
    pub amz_app_key_secret: Option<String>,
}

/// Authentication mechanism used for S3 HTTP requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum S3Auth {
    /// Standard AWS Signature Version 4 (`Authorization: AWS4-HMAC-SHA256 ...`).
    SigV4 {
        access_key_id: String,
        secret_access_key: String,
        session_token: Option<String>,
    },
    /// Header-based API key authentication (`amz-apikey: <key>`).
    AmzApiKey(String),
    /// Header-based App Key authentication (`amz-app-key` + `amz-app-key-secret`).
    AmzAppKey {
        app_key: String,
        app_key_secret: String,
    },
}

/// Resolved S3 client configuration ready for signing/auth and HTTP requests.
#[derive(Debug, Clone)]
pub struct S3ClientConfig {
    pub region: String,
    pub endpoint: Option<String>,
    pub path_style: bool,
    pub auth: S3Auth,
    pub storage_class: Option<String>,
    pub part_size: usize,
}

impl S3ClientConfig {
    /// Resolve S3 credentials and settings using standard precedence:
    /// 1. CLI overrides
    /// 2. Environment variables (`AWS_*`)
    /// 3. `[s3]` section in `ehcopy.toml`
    /// 4. `~/.aws/credentials` and `~/.aws/config` (for the active profile)
    pub fn resolve(cli: &S3CliOverrides, file_cfg: &S3FileConfig) -> Result<Self, S3Error> {
        let profile = cli
            .profile
            .clone()
            .or_else(|| non_empty_env("AWS_PROFILE"))
            .or_else(|| non_empty_env("AWS_DEFAULT_PROFILE"))
            .or_else(|| file_cfg.profile.clone())
            .unwrap_or_else(|| "default".to_string());

        let (aws_creds_map, aws_cfg_map) = load_aws_shared_files(&profile);

        // Authentication precedence:
        // 1. `amz-apikey` (CLI `--s3-amz-apikey` or env `AMZ_APIKEY`)
        // 2. `amz-app-key` + `amz-app-key-secret` (CLI or env `AMZ_APP_KEY` + `AMZ_APP_KEY_SECRET`)
        // 3. Standard AWS SigV4 (`AWS_*` env vars, `[s3]` in ehcopy.toml, or `~/.aws/credentials`)
        let amz_apikey = cli
            .amz_apikey
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| non_empty_env("AMZ_APIKEY"));

        let amz_app_key = cli
            .amz_app_key
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| non_empty_env("AMZ_APP_KEY"));

        let amz_app_key_secret = cli
            .amz_app_key_secret
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| non_empty_env("AMZ_APP_KEY_SECRET"));

        let auth = if let Some(api_key) = amz_apikey {
            S3Auth::AmzApiKey(api_key)
        } else if amz_app_key.is_some() || amz_app_key_secret.is_some() {
            match (amz_app_key, amz_app_key_secret) {
                (Some(app_key), Some(app_key_secret)) => S3Auth::AmzAppKey {
                    app_key,
                    app_key_secret,
                },
                (Some(_), None) => {
                    return Err(S3Error::Config(
                        "amz-app-key was provided without amz-app-key-secret (set --s3-amz-app-key-secret or AMZ_APP_KEY_SECRET)"
                            .to_string(),
                    ));
                }
                (None, Some(_)) => {
                    return Err(S3Error::Config(
                        "amz-app-key-secret was provided without amz-app-key (set --s3-amz-app-key or AMZ_APP_KEY)"
                            .to_string(),
                    ));
                }
                (None, None) => unreachable!(),
            }
        } else {
            let access_key_id = non_empty_env("AWS_ACCESS_KEY_ID")
                .or_else(|| file_cfg.access_key_id.clone().filter(|s| !s.is_empty()))
                .or_else(|| aws_creds_map.get("aws_access_key_id").cloned())
                .or_else(|| aws_cfg_map.get("aws_access_key_id").cloned())
                .ok_or_else(|| {
                    S3Error::Config(
                        "S3 credentials not found. Provide AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY (or ~/.aws/credentials / [s3] in ehcopy.toml), --s3-amz-apikey (AMZ_APIKEY), or --s3-amz-app-key + --s3-amz-app-key-secret (AMZ_APP_KEY + AMZ_APP_KEY_SECRET)"
                            .to_string(),
                    )
                })?;

            let secret_access_key = non_empty_env("AWS_SECRET_ACCESS_KEY")
                .or_else(|| file_cfg.secret_access_key.clone().filter(|s| !s.is_empty()))
                .or_else(|| aws_creds_map.get("aws_secret_access_key").cloned())
                .or_else(|| aws_cfg_map.get("aws_secret_access_key").cloned())
                .ok_or_else(|| {
                    S3Error::Config(
                        "AWS secret key not found. Set AWS_SECRET_ACCESS_KEY, configure [s3] in ehcopy.toml, or add credentials to ~/.aws/credentials"
                            .to_string(),
                    )
                })?;

            let session_token = non_empty_env("AWS_SESSION_TOKEN")
                .or_else(|| file_cfg.session_token.clone().filter(|s| !s.is_empty()))
                .or_else(|| aws_creds_map.get("aws_session_token").cloned())
                .or_else(|| aws_cfg_map.get("aws_session_token").cloned());

            S3Auth::SigV4 {
                access_key_id,
                secret_access_key,
                session_token,
            }
        };

        let region = cli
            .region
            .clone()
            .filter(|s| !s.is_empty())
            .or_else(|| non_empty_env("AWS_REGION"))
            .or_else(|| non_empty_env("AWS_DEFAULT_REGION"))
            .or_else(|| file_cfg.region.clone().filter(|s| !s.is_empty()))
            .or_else(|| aws_cfg_map.get("region").cloned())
            .or_else(|| aws_creds_map.get("region").cloned())
            .unwrap_or_else(|| "us-east-1".to_string());

        let endpoint = cli
            .endpoint
            .clone()
            .filter(|s| !s.is_empty())
            .or_else(|| non_empty_env("AWS_ENDPOINT_URL_S3"))
            .or_else(|| non_empty_env("AWS_ENDPOINT_URL"))
            .or_else(|| file_cfg.endpoint.clone().filter(|s| !s.is_empty()))
            .or_else(|| aws_cfg_map.get("endpoint_url").cloned())
            .map(|e| e.trim_end_matches('/').to_string());

        // Path-style:
        // - CLI `--s3-path-style` forces true
        // - Otherwise check `ehcopy.toml` `path_style`
        // - Otherwise default to true when a custom endpoint is used (MinIO, LocalStack, Ceph, etc.),
        //   and false for standard AWS S3 (virtual-hosted style).
        let path_style = if cli.path_style {
            true
        } else if let Some(ps) = file_cfg.path_style {
            ps
        } else {
            endpoint.is_some()
        };

        let storage_class = cli
            .storage_class
            .clone()
            .filter(|s| !s.is_empty())
            .or_else(|| file_cfg.storage_class.clone().filter(|s| !s.is_empty()));

        let part_size_raw = cli
            .part_size
            .as_deref()
            .or(file_cfg.part_size.as_deref());
        let part_size = if let Some(ps_str) = part_size_raw {
            let parsed = parse_byte_size(ps_str)? as usize;
            if parsed < MIN_PART_SIZE {
                return Err(S3Error::Config(format!(
                    "S3 part size {} is below the 5MB S3 minimum",
                    ps_str
                )));
            }
            parsed.min(MAX_PART_SIZE)
        } else {
            DEFAULT_PART_SIZE
        };

        Ok(Self {
            region,
            endpoint,
            path_style,
            auth,
            storage_class,
            part_size,
        })
    }
}

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
}

fn load_aws_shared_files(profile: &str) -> (HashMap<String, String>, HashMap<String, String>) {
    let creds_path = std::env::var_os("AWS_SHARED_CREDENTIALS_FILE")
        .map(PathBuf::from)
        .or_else(|| home_dir().map(|h| h.join(".aws").join("credentials")));

    let config_path = std::env::var_os("AWS_CONFIG_FILE")
        .map(PathBuf::from)
        .or_else(|| home_dir().map(|h| h.join(".aws").join("config")));

    let creds = creds_path
        .as_deref()
        .map(|p| parse_ini_section(p, profile, false))
        .unwrap_or_default();
    let cfg = config_path
        .as_deref()
        .map(|p| parse_ini_section(p, profile, true))
        .unwrap_or_default();

    (creds, cfg)
}

/// Minimal INI parser for `~/.aws/credentials` and `~/.aws/config`.
/// In `~/.aws/config`, non-default profiles use `[profile <name>]`, whereas in
/// `~/.aws/credentials`, profiles use `[<name>]`.
pub fn parse_ini_section(
    path: &Path,
    profile: &str,
    is_config_file: bool,
) -> HashMap<String, String> {
    let Ok(content) = std::fs::read_to_string(path) else {
        return HashMap::new();
    };
    parse_ini_str(&content, profile, is_config_file)
}

pub fn parse_ini_str(
    content: &str,
    profile: &str,
    is_config_file: bool,
) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let mut in_target = false;

    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(section) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            let section = section.trim();
            in_target = if is_config_file && profile != "default" {
                section == format!("profile {}", profile) || section == profile
            } else {
                section == profile
            };
            continue;
        }
        if in_target {
            if let Some((k, v)) = line.split_once('=') {
                let key = k.trim().to_ascii_lowercase();
                let val = v.trim().to_string();
                if !key.is_empty() && !val.is_empty() {
                    map.insert(key, val);
                }
            }
        }
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_aws_credentials_and_config() {
        let creds = "\
[default]
aws_access_key_id = AKIA_DEFAULT
aws_secret_access_key = SECRET_DEFAULT

[prod]
aws_access_key_id = AKIA_PROD
aws_secret_access_key = SECRET_PROD
aws_session_token = TOK_PROD
";
        let d = parse_ini_str(creds, "default", false);
        assert_eq!(d.get("aws_access_key_id").unwrap(), "AKIA_DEFAULT");
        assert_eq!(d.get("aws_secret_access_key").unwrap(), "SECRET_DEFAULT");

        let p = parse_ini_str(creds, "prod", false);
        assert_eq!(p.get("aws_access_key_id").unwrap(), "AKIA_PROD");
        assert_eq!(p.get("aws_session_token").unwrap(), "TOK_PROD");

        let cfg = "\
[default]
region = us-west-2

[profile prod]
region = eu-central-1
endpoint_url = https://s3.custom.example
";
        let dc = parse_ini_str(cfg, "default", true);
        assert_eq!(dc.get("region").unwrap(), "us-west-2");

        let pc = parse_ini_str(cfg, "prod", true);
        assert_eq!(pc.get("region").unwrap(), "eu-central-1");
        assert_eq!(pc.get("endpoint_url").unwrap(), "https://s3.custom.example");
    }

    #[test]
    fn test_resolve_amz_apikey_and_app_key_auth() {
        let cli_api = S3CliOverrides {
            amz_apikey: Some("my-api-key-123".to_string()),
            endpoint: Some("https://s3-gw.example.com".to_string()),
            ..S3CliOverrides::default()
        };
        let resolved = S3ClientConfig::resolve(&cli_api, &S3FileConfig::default()).unwrap();
        assert_eq!(resolved.auth, S3Auth::AmzApiKey("my-api-key-123".to_string()));

        let cli_app = S3CliOverrides {
            amz_app_key: Some("app-key-1".to_string()),
            amz_app_key_secret: Some("app-secret-2".to_string()),
            ..S3CliOverrides::default()
        };
        let resolved_app = S3ClientConfig::resolve(&cli_app, &S3FileConfig::default()).unwrap();
        assert_eq!(
            resolved_app.auth,
            S3Auth::AmzAppKey {
                app_key: "app-key-1".to_string(),
                app_key_secret: "app-secret-2".to_string(),
            }
        );

        let cli_partial = S3CliOverrides {
            amz_app_key: Some("only-key".to_string()),
            ..S3CliOverrides::default()
        };
        assert!(S3ClientConfig::resolve(&cli_partial, &S3FileConfig::default()).is_err());
    }
}
