use crate::CoreError;
use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IssueStatus {
    Retry,
    Manual,
    Skipped,
}

impl IssueStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Retry => "RETRY",
            Self::Manual => "MANUAL",
            Self::Skipped => "SKIPPED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim() {
            "RETRY" => Some(Self::Retry),
            "MANUAL" => Some(Self::Manual),
            "SKIPPED" => Some(Self::Skipped),
            _ => None,
        }
    }
}

impl fmt::Display for IssueStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IssueReason {
    LockedSource,
    ChangedDuringRead,
    PermissionDenied,
    IllegalWinChars,
    CaseCollision,
    UnsupportedSymlink,
    MalformedBatchLine,
    VerificationFailed,
    IoError,
    Other(String),
}

impl IssueReason {
    pub fn as_str(&self) -> &str {
        match self {
            Self::LockedSource => "LOCKED_SOURCE",
            Self::ChangedDuringRead => "CHANGED_DURING_READ",
            Self::PermissionDenied => "PERMISSION_DENIED",
            Self::IllegalWinChars => "ILLEGAL_WIN_CHARS",
            Self::CaseCollision => "CASE_COLLISION",
            Self::UnsupportedSymlink => "UNSUPPORTED_SYMLINK",
            Self::MalformedBatchLine => "MALFORMED_BATCH_LINE",
            Self::VerificationFailed => "VERIFICATION_FAILED",
            Self::IoError => "IO_ERROR",
            Self::Other(s) => s.as_str(),
        }
    }

    pub fn parse(s: &str) -> Self {
        match s.trim() {
            "LOCKED_SOURCE" => Self::LockedSource,
            "CHANGED_DURING_READ" => Self::ChangedDuringRead,
            "PERMISSION_DENIED" => Self::PermissionDenied,
            "ILLEGAL_WIN_CHARS" => Self::IllegalWinChars,
            "CASE_COLLISION" => Self::CaseCollision,
            "UNSUPPORTED_SYMLINK" => Self::UnsupportedSymlink,
            "MALFORMED_BATCH_LINE" => Self::MalformedBatchLine,
            "VERIFICATION_FAILED" => Self::VerificationFailed,
            "IO_ERROR" => Self::IoError,
            other => Self::Other(other.to_string()),
        }
    }
}

impl fmt::Display for IssueReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueRecord {
    pub status: IssueStatus,
    pub reason: IssueReason,
    pub action: String,
    pub src: String,
    pub dst: String,
}

#[derive(Debug, Clone, Default)]
pub struct ManifestParseResult {
    pub records: Vec<IssueRecord>,
    pub malformed_lines: Vec<(usize, String)>,
}

fn sanitize_tsv_field(s: &str) -> String {
    s.replace(['\t', '\r', '\n'], " ")
}

/// Format issues as a plain-text, human-editable, re-ingestible TSV manifest.
pub fn format_manifest(
    mode: &str,
    generated_at: DateTime<FixedOffset>,
    filename_hint: &str,
    records: &[IssueRecord],
) -> String {
    let mut out = String::new();
    out.push_str("# eh.Copy Issue & Retry Manifest\n");
    out.push_str(&format!(
        "# Mode: {} | Generated: {}\n",
        mode,
        generated_at.to_rfc3339()
    ));
    out.push_str("# Edit DST paths to resolve naming conflicts, remove lines to skip, then run:\n");
    out.push_str(&format!("#   ehcopy run --manifest {}\n", filename_hint));
    out.push_str("#\n");
    out.push_str("# STATUS\tREASON\tACTION\tSRC\tDST\n");

    for rec in records {
        out.push_str(&format!(
            "{}\t{}\t{}\t{}\t{}\n",
            rec.status.as_str(),
            sanitize_tsv_field(rec.reason.as_str()),
            sanitize_tsv_field(&rec.action),
            sanitize_tsv_field(&rec.src),
            sanitize_tsv_field(&rec.dst),
        ));
    }
    out
}

pub fn write_manifest(
    path: &Path,
    mode: &str,
    generated_at: DateTime<FixedOffset>,
    records: &[IssueRecord],
) -> Result<(), CoreError> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let filename_hint = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("ehcopy-issues.txt");
    let content = format_manifest(mode, generated_at, filename_hint, records);
    std::fs::write(path, content)?;
    Ok(())
}

pub fn parse_manifest_str(input: &str) -> ManifestParseResult {
    let mut result = ManifestParseResult::default();
    let input = input.strip_prefix('\u{FEFF}').unwrap_or(input);

    for (idx, raw_line) in input.lines().enumerate() {
        let line_no = idx + 1;
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }

        let cols: Vec<&str> = line.split('\t').collect();
        if cols.len() != 5 {
            result.malformed_lines.push((
                line_no,
                format!("expected 5 TSV columns, found {}", cols.len()),
            ));
            continue;
        }

        let Some(status) = IssueStatus::parse(cols[0]) else {
            result
                .malformed_lines
                .push((line_no, format!("unknown status '{}'", cols[0])));
            continue;
        };

        result.records.push(IssueRecord {
            status,
            reason: IssueReason::parse(cols[1]),
            action: cols[2].to_string(),
            src: cols[3].to_string(),
            dst: cols[4].to_string(),
        });
    }

    result
}

pub fn parse_manifest_file(path: &Path) -> Result<ManifestParseResult, CoreError> {
    let content = std::fs::read_to_string(path)?;
    Ok(parse_manifest_str(&content))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Local;

    #[test]
    fn test_manifest_roundtrip() {
        let records = vec![
            IssueRecord {
                status: IssueStatus::Retry,
                reason: IssueReason::LockedSource,
                action: "Retry later when app closes".to_string(),
                src: "/data/db/app.lock".to_string(),
                dst: r"D:\backup\db\app.lock".to_string(),
            },
            IssueRecord {
                status: IssueStatus::Manual,
                reason: IssueReason::IllegalWinChars,
                action: "Rename DST path and re-run".to_string(),
                src: "/data/notes/a:b.txt".to_string(),
                dst: r"D:\backup\notes\a:b.txt".to_string(),
            },
            IssueRecord {
                status: IssueStatus::Skipped,
                reason: IssueReason::UnsupportedSymlink,
                action: "Enable --dereference-links".to_string(),
                src: "/data/current".to_string(),
                dst: r"D:\backup\current".to_string(),
            },
        ];

        let now = Local::now().fixed_offset();
        let text = format_manifest("client-server", now, "ehcopy-issues-test.txt", &records);
        let parsed = parse_manifest_str(&text);
        assert!(parsed.malformed_lines.is_empty());
        assert_eq!(parsed.records, records);
    }
}
