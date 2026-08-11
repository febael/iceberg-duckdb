//! Small shared utilities used across the compactor: logging, byte
//! formatting, timestamp formatting, and version-directory naming.
//!
//! In the C++ codebase this logic was duplicated three times (once in
//! `compactor_base`, once inline in `compactor_v3.cpp`, once inline in
//! `api_server.cpp`). Here it lives exactly once.

use chrono::Local;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Mutex;

static LOG_FILE: Mutex<Option<std::fs::File>> = Mutex::new(None);

/// Initialize (once) and write a line to both stdout and `compactor.log`,
/// each line prefixed with a millisecond timestamp in the file.
pub fn log(msg: &str) {
    println!("{msg}");

    let mut guard = LOG_FILE.lock().unwrap();
    if guard.is_none() {
        *guard = OpenOptions::new()
            .create(true)
            .append(true)
            .open("compactor.log")
            .ok();
    }
    if let Some(f) = guard.as_mut() {
        let ts = Local::now().format("%Y-%m-%d %H:%M:%S%.3f");
        let _ = writeln!(f, "{ts} {msg}");
        let _ = f.flush();
    }
}

/// Convenience macro so call sites read like the old `LOG(x << y << z)`.
#[macro_export]
macro_rules! log {
    ($($arg:tt)*) => {
        $crate::core::util::log(&format!($($arg)*))
    };
}

/// Current time as `HH:MM:SS.mmm`, used in log lines that report timing.
pub fn now_str() -> String {
    Local::now().format("%H:%M:%S%.3f").to_string()
}

/// Format a byte count as e.g. "1.23 GB". Precision is always 2 decimal
/// places (the C++ `compactor_base` version used 2; `compactor_v3.cpp` had
/// its own copy using 1 - we standardize on 2 here).
pub fn format_bytes(bytes: i64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut size = bytes as f64;
    let mut unit = 0;
    while size >= 1024.0 && unit < UNITS.len() - 1 {
        size /= 1024.0;
        unit += 1;
    }
    format!("{size:.2} {}", UNITS[unit])
}

/// Format a version directory name: `v00001M` for a major version (minor
/// == 0) or `v00001m003` for minor version 3 of major version 1.
pub fn format_version(major: u32, minor: u32) -> String {
    if minor == 0 {
        format!("v{major:05}M")
    } else {
        format!("v{major:05}m{minor:03}")
    }
}

/// Parse a version directory name back into (major, minor). Returns
/// `(0, 0)` if the name doesn't match the expected pattern.
pub fn parse_version(name: &str) -> (u32, u32) {
    // Expected: v#####M  or  v#####m###
    if !name.starts_with('v') || name.len() < 7 {
        return (0, 0);
    }
    let rest = &name[1..];
    let (digits, tail) = rest.split_at(5.min(rest.len()));
    let major: u32 = match digits.parse() {
        Ok(m) => m,
        Err(_) => return (0, 0),
    };
    if tail == "M" {
        (major, 0)
    } else if tail.starts_with('m') && tail.len() == 4 {
        match tail[1..].parse::<u32>() {
            Ok(minor) => (major, minor),
            Err(_) => (0, 0),
        }
    } else {
        (0, 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_roundtrip_major() {
        assert_eq!(format_version(1, 0), "v00001M");
        assert_eq!(parse_version("v00001M"), (1, 0));
    }

    #[test]
    fn version_roundtrip_minor() {
        assert_eq!(format_version(1, 3), "v00001m003");
        assert_eq!(parse_version("v00001m003"), (1, 3));
    }

    #[test]
    fn version_junk() {
        assert_eq!(parse_version("current"), (0, 0));
        assert_eq!(parse_version(""), (0, 0));
    }

    #[test]
    fn bytes_format() {
        assert_eq!(format_bytes(0), "0.00 B");
        assert_eq!(format_bytes(1024), "1.00 KB");
        assert_eq!(format_bytes(1536), "1.50 KB");
    }
}
