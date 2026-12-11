//! SFG automation, Rust port of the Python pre_data service. Same port, routes, tables and files;
//! built for low memory: one thread, one process, data streamed instead of held.
//!
//!   pre_rust          serve the API on 0.0.0.0:8090 (what the container runs)
//!   pre_rust sync     run the full sync once and print the result (like refresh.py)
//!   pre_rust build    rebuild CSVs, manifest and dashboard from data/*.json (no fetch, no DB)
//!
//! Paths (data/, audit-report.csv, .env, outputs) are relative to the working directory.

mod api;
mod dash;
mod env;
mod jstream;
mod load;
mod pull;
mod pyfmt;
mod sync;
mod tables;

use std::process::ExitCode;

fn main() -> ExitCode {
    let root = std::env::current_dir().expect("working directory");
    env::init(&root);
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("tokio runtime");
    let code = rt.block_on(async {
        match std::env::args().nth(1).as_deref() {
            None | Some("serve") => match api::serve(root).await {
                Ok(()) => 0,
                Err(e) => {
                    eprintln!("{e}");
                    1
                }
            },
            Some("sync") => sync::cli(root).await,
            Some("build") => {
                let mut log = sync::Log::default();
                let r = tables::gen_tables(&root, &mut log)
                    .and_then(|_| dash::analyze(&root, &mut log))
                    .and_then(|d| dash::build_dashboard(&root, &d, &mut log));
                match r {
                    Ok(()) => 0,
                    Err(e) => {
                        eprintln!("{e}");
                        1
                    }
                }
            }
            Some(other) => {
                eprintln!("unknown command {other:?}; use: serve | sync | build");
                2
            }
        }
    });
    ExitCode::from(code as u8)
}
