use crate::manifest::{IssueReason, IssueRecord, IssueStatus};
use crate::CoreError;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchPair {
    pub line_number: usize,
    pub src: String,
    pub dst: String,
}

#[derive(Debug, Clone, Default)]
pub struct BatchParseResult {
    pub pairs: Vec<BatchPair>,
    pub issues: Vec<IssueRecord>,
}

/// Windows-safe 2-token `SRC TRG` batch file parser.
///
/// Strict rules:
/// 1. Never treats `\` as an escape character (preserves Windows/UNC paths verbatim).
/// 2. Strips UTF-8 BOM (`\u{FEFF}`) on line 1 and handles CRLF (`\r\n`) and LF (`\n`).
/// 3. Skips blank lines and lines whose first non-whitespace character is `#`.
/// 4. Parses exactly 2 tokens separated by one or more spaces or tabs.
/// 5. A token starting with `"` reads verbatim until closing `"`; `""` inside quotes = literal `"`.
/// 6. Malformed lines are recorded as `MANUAL` issues without aborting valid lines.
pub fn parse_batch_str(input: &str) -> BatchParseResult {
    let mut result = BatchParseResult::default();
    let input = input.strip_prefix('\u{FEFF}').unwrap_or(input);

    for (idx, raw_line) in input.lines().enumerate() {
        let line_no = idx + 1;
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let trimmed = line.trim();

        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }

        match parse_two_tokens(line) {
            Ok((src, dst)) => {
                result.pairs.push(BatchPair {
                    line_number: line_no,
                    src,
                    dst,
                });
            }
            Err(reason_msg) => {
                result.issues.push(IssueRecord {
                    status: IssueStatus::Manual,
                    reason: IssueReason::MalformedBatchLine,
                    action: format!("Fix batch line {}: {}", line_no, reason_msg),
                    src: trimmed.to_string(),
                    dst: String::new(),
                });
            }
        }
    }

    result
}

pub fn parse_batch_file(path: &Path) -> Result<BatchParseResult, CoreError> {
    let content = std::fs::read_to_string(path)?;
    Ok(parse_batch_str(&content))
}

fn parse_two_tokens(line: &str) -> Result<(String, String), String> {
    let mut chars = line.chars().peekable();
    let mut tokens = Vec::with_capacity(2);

    while let Some(&ch) = chars.peek() {
        if ch == ' ' || ch == '\t' {
            chars.next();
            continue;
        }

        if ch == '"' {
            // Consume opening quote
            chars.next();
            let mut token = String::new();
            let mut closed = false;
            while let Some(c) = chars.next() {
                if c == '"' {
                    if chars.peek() == Some(&'"') {
                        // Doubled quote "" -> literal "
                        chars.next();
                        token.push('"');
                    } else {
                        closed = true;
                        break;
                    }
                } else {
                    // Backslashes and spaces are preserved verbatim!
                    token.push(c);
                }
            }
            if !closed {
                return Err("unclosed double quote".to_string());
            }
            // After closing quote, next char (if any) must be whitespace
            if let Some(&next_ch) = chars.peek() {
                if next_ch != ' ' && next_ch != '\t' {
                    return Err(format!(
                        "unexpected character '{}' immediately after closing quote",
                        next_ch
                    ));
                }
            }
            tokens.push(token);
        } else {
            let mut token = String::new();
            while let Some(&c) = chars.peek() {
                if c == ' ' || c == '\t' {
                    break;
                }
                token.push(c);
                chars.next();
            }
            tokens.push(token);
        }
    }

    match tokens.len() {
        2 => {
            let dst = tokens.pop().unwrap();
            let src = tokens.pop().unwrap();
            if src.is_empty() || dst.is_empty() {
                return Err("empty SRC or TRG token".to_string());
            }
            Ok((src, dst))
        }
        0 | 1 => Err(format!(
            "expected 2 tokens (SRC TRG), found {}",
            tokens.len()
        )),
        n => Err(format!("expected 2 tokens (SRC TRG), found {}", n)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_windows_paths_and_quotes_and_bom_and_crlf() {
        let input = "\u{FEFF}# Comments and blank lines are ignored\r\n\
            \r\n\
            \"C:\\src path\\folder A\" \"D:\\trg path\\folder A\"\r\n\
            C:\\simple\\file1.bin D:\\backup\\file1.bin\r\n\
            \"\\\\fileserver\\share\\my docs\" \"E:\\archive\\my docs\"\r\n\
            /data/logs/app.log\t/mnt/backup/logs/app.log\n\
            \"/data/with spaces/dir\" ehcopy://10.0.0.5:9000/backup/dir\n\
            \"C:\\trailing backslash\\\" \"D:\\out\\\"\n\
            \"C:\\quoted \"\"name\"\"\\a\" \"D:\\out\\a\"\n";

        let parsed = parse_batch_str(input);
        assert!(
            parsed.issues.is_empty(),
            "unexpected issues: {:?}",
            parsed.issues
        );
        assert_eq!(parsed.pairs.len(), 7);

        assert_eq!(parsed.pairs[0].src, r"C:\src path\folder A");
        assert_eq!(parsed.pairs[0].dst, r"D:\trg path\folder A");
        assert_eq!(parsed.pairs[1].src, r"C:\simple\file1.bin");
        assert_eq!(parsed.pairs[1].dst, r"D:\backup\file1.bin");
        assert_eq!(parsed.pairs[2].src, r"\\fileserver\share\my docs");
        assert_eq!(parsed.pairs[2].dst, r"E:\archive\my docs");
        assert_eq!(parsed.pairs[3].src, "/data/logs/app.log");
        assert_eq!(parsed.pairs[3].dst, "/mnt/backup/logs/app.log");
        assert_eq!(parsed.pairs[4].src, "/data/with spaces/dir");
        assert_eq!(parsed.pairs[4].dst, "ehcopy://10.0.0.5:9000/backup/dir");
        assert_eq!(parsed.pairs[5].src, r"C:\trailing backslash\");
        assert_eq!(parsed.pairs[5].dst, r"D:\out\");
        assert_eq!(parsed.pairs[6].src, r#"C:\quoted "name"\a"#);
        assert_eq!(parsed.pairs[6].dst, r"D:\out\a");
    }

    #[test]
    fn test_malformed_lines_do_not_abort_valid_lines() {
        let input = "\
valid_src valid_dst
only_one_token
\"unclosed quote dst
a b c
\"good src\" \"good dst\"
";
        let parsed = parse_batch_str(input);
        assert_eq!(parsed.pairs.len(), 2);
        assert_eq!(parsed.pairs[0].src, "valid_src");
        assert_eq!(parsed.pairs[1].src, "good src");
        assert_eq!(parsed.issues.len(), 3);
        assert_eq!(parsed.issues[0].status, IssueStatus::Manual);
        assert_eq!(parsed.issues[0].reason, IssueReason::MalformedBatchLine);
        assert!(parsed.issues[0].action.contains("line 2"));
        assert!(parsed.issues[1].action.contains("line 3"));
        assert!(parsed.issues[2].action.contains("line 4"));
    }
}
