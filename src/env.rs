//! .env handling like python-dotenv's load_dotenv (never overrides the real environment).

use std::collections::HashMap;
use std::path::Path;
use std::sync::OnceLock;

static DOT: OnceLock<HashMap<String, String>> = OnceLock::new();

pub fn init(root: &Path) {
    let _ = DOT.set(file(&root.join(".env")));
}

/// Parse a .env file; a missing file is empty. Accepts `KEY = value`, quotes, `export`, comments.
pub fn file(p: &Path) -> HashMap<String, String> {
    let mut m = HashMap::new();
    let Ok(text) = std::fs::read_to_string(p) else { return m };
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line);
        let Some((k, v)) = line.split_once('=') else { continue };
        let v = v.trim();
        let v = if v.len() >= 2 && ((v.starts_with('"') && v.ends_with('"')) || (v.starts_with('\'') && v.ends_with('\''))) {
            v[1..v.len() - 1].to_string()
        } else {
            v.split(" #").next().unwrap_or("").trim_end().to_string()
        };
        m.insert(k.trim().to_string(), v);
    }
    m
}

/// Process env first, then the .env file; empty counts as unset (Python's `or` chains).
pub fn get(k: &str) -> Option<String> {
    std::env::var(k)
        .ok()
        .filter(|v| !v.is_empty())
        .or_else(|| DOT.get()?.get(k).cloned().filter(|v| !v.is_empty()))
}
