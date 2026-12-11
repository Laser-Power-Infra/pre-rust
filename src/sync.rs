//! refresh.py + schedular_function/sync_job.py: run every step in order, stop at the first
//! failure, return the same result object. Runs in-process (no child processes).

use crate::pyfmt::{dumps, J, PY};
use crate::{dash, env, load, pull, tables};
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

pub const JOB: &str = "sfg-sync";
static RUNNING: AtomicBool = AtomicBool::new(false);

/// Step output: printed live, and the last 12 lines + the "Mirrored" line kept for the result.
#[derive(Default)]
pub struct Log {
    tail: VecDeque<String>,
    pub mirrored: String,
}

impl Log {
    pub fn line(&mut self, s: impl AsRef<str>) {
        for l in s.as_ref().split('\n') {
            println!("{l}");
            if self.mirrored.is_empty() && l.starts_with("Mirrored") {
                self.mirrored = l.trim().to_string();
            }
            if self.tail.len() == 12 {
                self.tail.pop_front();
            }
            self.tail.push_back(l.to_string());
        }
    }
}

pub struct Ctx {
    pub root: PathBuf,
    pub token: String,
    pub http: reqwest::Client,
    pub log: Log,
}

const STEPS: [&str; 12] = [
    "pull_all.py", "pull_oracle.py", "pull_feed.py", "pull_input.py", "pull_ppt.py",
    "pull_requests.py", "pull_transporters.py", "gen_tables.py", "load_db.py",
    "load_json_cache.py", "analyze.py", "build_dashboard.py",
];

/// refresh.py: Ok = exit 0, Err = a step failed (exit 1).
async fn refresh(ctx: &mut Ctx) -> Result<(), ()> {
    let mut entries = Vec::new();
    let mut data = J::Null;
    for step in STEPS {
        ctx.log.line(format!("\n===== {step} {}", "=".repeat(60 - step.len())));
        let r = match step {
            "pull_all.py" => pull::pull_all(ctx).await,
            "pull_oracle.py" => pull::pull_oracle(ctx).await,
            "pull_feed.py" => pull::pull_feed(ctx).await,
            "pull_input.py" => pull::pull_input(ctx).await,
            "pull_ppt.py" => pull::pull_ppt(ctx).await,
            "pull_requests.py" => pull::pull_requests(ctx).await,
            "pull_transporters.py" => pull::pull_transporters(ctx).await,
            "gen_tables.py" => tables::gen_tables(&ctx.root, &mut ctx.log).map(|e| entries = e),
            "load_db.py" => load::load_db(&ctx.root, &entries, &mut ctx.log).await,
            "load_json_cache.py" => load::load_json_cache(&ctx.root, &mut ctx.log).await,
            "analyze.py" => dash::analyze(&ctx.root, &mut ctx.log).map(|d| data = d),
            _ => dash::build_dashboard(&ctx.root, &data, &mut ctx.log),
        };
        trim();
        if let Err(e) = r {
            ctx.log.line(e);
            ctx.log.line(format!("\n{step} failed (exit 1); stopping."));
            return Err(());
        }
    }
    ctx.log.line(format!("\n{}", "=".repeat(66)));
    ctx.log.line("Refresh complete. If the server is running, just reload:");
    ctx.log.line("  http://127.0.0.1:8080/viewer.html      (tables)");
    ctx.log.line("  http://127.0.0.1:8080/dashboard.html   (charts)");
    ctx.log.line("Server not running? start it with:");
    ctx.log.line("  python -m http.server 8080 --bind 0.0.0.0");
    Ok(())
}

fn token() -> String {
    env::get("SFG_TOKEN").or_else(|| env::get("super-auth-token")).unwrap_or_default().trim().to_string()
}

/// Python datetime.now(timezone.utc).isoformat()
fn iso_utc_now() -> String {
    let now = chrono::Utc::now();
    let us = now.timestamp_subsec_micros();
    let frac = if us == 0 { String::new() } else { format!(".{us:06}") };
    format!("{}{frac}+00:00", now.format("%Y-%m-%dT%H:%M:%S"))
}

/// Hand freed heap back to the OS (glibc keeps it otherwise, so RSS stays at the peak).
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn trim() {
    extern "C" {
        fn malloc_trim(pad: usize) -> i32;
    }
    // SAFETY: malloc_trim only releases free heap pages; no pointers are touched.
    unsafe {
        malloc_trim(0);
    }
}
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub fn trim() {}

struct Release;
impl Drop for Release {
    fn drop(&mut self) {
        RUNNING.store(false, Ordering::SeqCst);
    }
}

/// sync_job.run_sfg_sync(). None = a run is already in flight.
pub async fn run_sfg_sync(root: PathBuf) -> Option<J> {
    if RUNNING.swap(true, Ordering::SeqCst) {
        return None;
    }
    let _release = Release;
    let started = Instant::now();
    let started_at = J::Str(iso_utc_now());
    let job = || ("job".to_string(), J::Str(JOB.into()));
    let token = token();
    if token.is_empty() {
        return Some(J::Obj(vec![
            ("success".into(), J::Bool(false)), job(), ("startedAt".into(), started_at),
            ("elapsedMs".into(), J::Int("0".into())),
            ("error".into(), J::Str("no SFG token (set SFG_TOKEN env or super-auth-token in .env)".into())),
        ]));
    }
    // shortcut: one read timeout (the longest Python used, 120s) for every pull instead of 30/60/90/120.
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(60))
        .read_timeout(Duration::from_secs(120))
        .user_agent("sfg-automation")
        .build()
        .expect("http client");
    let mut ctx = Ctx { root, token, http, log: Log::default() };
    let rc = if refresh(&mut ctx).await.is_ok() { 0 } else { 1 };
    let tail: Vec<String> = ctx.log.tail.iter().cloned().collect();
    let mirrored = std::mem::take(&mut ctx.log.mirrored);
    drop(ctx); // frees the HTTP client and its connection pool
    trim();
    Some(J::Obj(vec![
        ("success".into(), J::Bool(rc == 0)), job(), ("startedAt".into(), started_at),
        ("elapsedMs".into(), J::Int(started.elapsed().as_millis().to_string())),
        ("steps".into(), J::Obj(vec![
            ("returncode".into(), J::Int(rc.to_string())),
            ("mirrored".into(), J::Str(mirrored)),
            ("tail".into(), J::Str(tail.join("\n"))),
        ])),
    ]))
}

/// `pre_rust sync`: one run, printed like `python sync_job.py`.
pub async fn cli(root: PathBuf) -> i32 {
    match run_sfg_sync(root).await {
        Some(r) => {
            println!("{}", dumps(&r, Some(2), true, PY));
            if crate::pyfmt::get(&r, "success") == Some(&J::Bool(true)) { 0 } else { 1 }
        }
        None => 1,
    }
}
