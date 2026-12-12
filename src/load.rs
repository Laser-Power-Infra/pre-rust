//! load_db.py + load_json_cache.py: mirror the CSVs into Postgres schema `sfg`
//! (TRUNCATE + COPY per table, one transaction each) and cache the non-tabular JSON.

use crate::env;
use crate::pyfmt::{commas, es, parse, take_chars};
use crate::sync::Log;
use crate::tables::Entry;
use bytes::Bytes;
use futures_util::SinkExt;
use std::collections::HashMap;
use std::io::Read;
use std::path::Path;
use tokio_postgres::{Client, NoTls};

// shortcut: no TLS to Postgres (fine on the docker network); add tokio-postgres-rustls if
// DATABASE_URL ever needs sslmode=require.
pub async fn connect(url: &str) -> Result<Client, String> {
    let (c, conn) = tokio_postgres::connect(url, NoTls).await.map_err(es)?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(c)
}

fn db_url() -> Result<String, String> {
    env::get("DATABASE_URL").ok_or("ERROR: DATABASE_URL not set (put it in .env).".into())
}

/// Sanitize a table stem into a safe lowercase identifier.
pub fn ident(name: &str) -> String {
    let mut s = String::new();
    let mut in_run = false;
    for c in name.to_lowercase().chars() {
        if c.is_ascii_lowercase() || c.is_ascii_digit() {
            s.push(c);
            in_run = false;
        } else if !in_run {
            s.push('_');
            in_run = true;
        }
    }
    let t = s.trim_matches('_');
    if t.is_empty() { "t".into() } else { t.into() }
}

/// Quote an identifier, escaping embedded quotes.
pub fn q(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Oracle queries not pulled; their tables are dropped on the next load.
pub const DROPPED: [&str; 2] = ["oracle_emp_punch_hist", "oracle_emp_allocation_hist"];

/// Every data table keeps this many days of syncs (rows tagged with `synced_at`).
pub const WINDOW: &str = "2 days";

/// CSV header -> unique, non-blank column names (order preserved).
/// `synced_at` is reserved, so a source column with that name becomes `synced_at_2`.
fn columns_of(header: &[String]) -> Vec<String> {
    let mut seen: HashMap<String, usize> = HashMap::from([("synced_at".to_string(), 1)]);
    header
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let mut c = c.trim().to_string();
            if c.is_empty() {
                c = format!("col_{i}");
            }
            match seen.get_mut(&c) {
                Some(n) => {
                    *n += 1;
                    format!("{c}_{n}")
                }
                None => {
                    seen.insert(c.clone(), 1);
                    c
                }
            }
        })
        .collect()
}

/// Append this sync's rows (tagged `synced_at`), then drop rows older than WINDOW.
/// The file is streamed into COPY in 64 KB chunks; the delete runs inside Postgres.
async fn load_one(c: &mut Client, table: &str, e: &Entry, path: &Path, synced_at: &str, log: &mut Log) -> Result<u64, String> {
    let tx = c.transaction().await.map_err(es)?;
    let cols = columns_of(&e.header);
    if cols.is_empty() {
        log.line(format!("SKIP {table}: empty header"));
        tx.commit().await.map_err(es)?;
        return Ok(0);
    }
    let existing: Vec<String> = tx
        .query(
            "SELECT column_name::text FROM information_schema.columns \
             WHERE table_schema='sfg' AND table_name=$1::text ORDER BY ordinal_position",
            &[&table],
        )
        .await
        .map_err(es)?
        .iter()
        .map(|r| r.get(0))
        .collect();
    let t = format!("sfg.{}", q(table));
    // synced_at defaults to this transaction's sync time, so COPY never has to send it.
    let default = format!("ALTER TABLE {t} ALTER COLUMN synced_at SET DEFAULT current_setting('sfg.synced_at', true)::timestamptz; \
                           CREATE INDEX ON {t} (synced_at);");
    let mut ddl = String::new();
    if existing.is_empty() {
        let defs: Vec<String> = cols.iter().map(|c| format!("{} text", q(c))).collect();
        ddl += &format!("CREATE TABLE {t} ({}, synced_at timestamptz); {default}", defs.join(", "));
    } else {
        // Tables from the old truncate-and-reload mirror: their rows get NULL synced_at
        // and are removed below, once this sync's rows are in.
        if !existing.iter().any(|c| c == "synced_at") {
            ddl += &format!("ALTER TABLE {t} ADD COLUMN synced_at timestamptz; {default}");
        }
        // Columns are only ever added (never dropped), so older syncs keep their data.
        for c in cols.iter().filter(|c| !existing.contains(c)) {
            ddl += &format!("ALTER TABLE {t} ADD COLUMN {} text;", q(c));
        }
    }
    ddl += &format!("SET LOCAL sfg.synced_at = '{synced_at}';");
    tx.batch_execute(&ddl).await.map_err(es)?;
    let collist: Vec<String> = cols.iter().map(|c| q(c)).collect();
    let sink = tx
        .copy_in::<_, Bytes>(&format!("COPY {t} ({}) FROM STDIN WITH (FORMAT csv, HEADER true)", collist.join(", ")))
        .await
        .map_err(es)?;
    futures_util::pin_mut!(sink);
    let mut f = std::fs::File::open(path).map_err(es)?;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf).map_err(es)?;
        if n == 0 {
            break;
        }
        sink.send(Bytes::copy_from_slice(&buf[..n])).await.map_err(es)?;
    }
    let n = sink.finish().await.map_err(es)?;
    tx.batch_execute(&format!(
        "DELETE FROM {t} WHERE synced_at IS NULL OR synced_at < '{synced_at}'::timestamptz - interval '{WINDOW}'"
    ))
    .await
    .map_err(es)?;
    tx.execute(
        "INSERT INTO sfg.sync_log(table_name, friendly_name, source_file, rows) VALUES ($1,$2,$3,$4)",
        &[&table, &e.name, &e.file, &(n as i32)],
    )
    .await
    .map_err(es)?;
    tx.commit().await.map_err(es)?;
    Ok(n)
}

/// load_db.py
pub async fn load_db(root: &Path, entries: &[Entry], log: &mut Log) -> Result<(), String> {
    let url = db_url()?;
    let mut c = connect(&url).await.map_err(|e| format!("ERROR: cannot connect to DATABASE_URL: {e}"))?;
    c.batch_execute(
        "CREATE SCHEMA IF NOT EXISTS sfg; CREATE TABLE IF NOT EXISTS sfg.sync_log(\
         id serial PRIMARY KEY, table_name text, friendly_name text, \
         source_file text, rows int, loaded_at timestamptz DEFAULT now())",
    )
    .await
    .map_err(es)?;
    for t in DROPPED {
        c.batch_execute(&format!("DROP TABLE IF EXISTS sfg.{t}")).await.map_err(es)?;
    }
    // One timestamp for the whole sync, so all tables of a run share it.
    let synced_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    log.line(format!("synced_at = {synced_at} (keeping {WINDOW})"));
    let (mut ok, mut total) = (0, 0u64);
    for e in entries {
        let path = root.join("data").join(&e.file);
        if !path.exists() {
            log.line(format!("SKIP data/{}: file missing", e.file));
            continue;
        }
        let table = ident(&e.file[..e.file.len() - 4]);
        match load_one(&mut c, &table, e, &path, &synced_at, log).await {
            Ok(n) => {
                ok += 1;
                total += n;
                log.line(format!("OK   sfg.{table:<34} {:>8} rows", commas(n)));
            }
            Err(err) => log.line(format!("SKIP sfg.{table}: {}", take_chars(&err, 120))),
        }
    }
    log.line(format!(
        "\nMirrored {ok}/{} tables, {} rows total into schema 'sfg'.",
        entries.len(),
        commas(total)
    ));
    Ok(())
}

// api path -> the data/<file>.json pull_all writes (path.strip('/').replace('/','_')).
const CACHED: [(&str, &str); 2] = [("/load-splits", "load-splits.json"), ("/ed-prod/sums", "ed-prod_sums.json")];

/// load_json_cache.py: non-tabular endpoint JSON -> sfg.json_cache (served by the API).
pub async fn load_json_cache(root: &Path, log: &mut Log) -> Result<(), String> {
    let url = db_url()?;
    let c = connect(&url).await?;
    c.batch_execute(
        "CREATE SCHEMA IF NOT EXISTS sfg; CREATE TABLE IF NOT EXISTS sfg.json_cache(\
         path text PRIMARY KEY, data jsonb, fetched_at timestamptz DEFAULT now())",
    )
    .await
    .map_err(es)?;
    let mut ok = 0;
    for (path, fname) in CACHED {
        let f = root.join("data").join(fname);
        let Ok(text) = std::fs::read_to_string(&f) else {
            log.line(format!("SKIP {path}: {fname} missing"));
            continue;
        };
        if parse(&text).is_none() {
            log.line(format!("SKIP {path}: bad JSON"));
            continue;
        }
        c.execute(
            "INSERT INTO sfg.json_cache(path, data, fetched_at) VALUES ($1, $2::text::jsonb, now()) \
             ON CONFLICT (path) DO UPDATE SET data=EXCLUDED.data, fetched_at=now()",
            &[&path, &text],
        )
        .await
        .map_err(es)?;
        ok += 1;
        log.line(format!("OK   {path}"));
    }
    log.line(format!("Cached {ok}/{} endpoints into sfg.json_cache.", CACHED.len()));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ident_and_columns_match_python() {
        assert_eq!(ident("stock-recon_counts"), "stock_recon_counts");
        assert_eq!(ident("--"), "t");
        assert_eq!(ident("Oracle_ABC 1"), "oracle_abc_1");
        let h: Vec<String> = ["a", "", "a", " b ", "a", "synced_at"].iter().map(|s| s.to_string()).collect();
        assert_eq!(columns_of(&h), ["a", "col_1", "a_2", "b", "a_3", "synced_at_2"]);
    }
    #[test]
    fn cache_keys_match_pull_all_files() {
        for (p, f) in CACHED {
            assert_eq!(f, format!("{}.json", p.trim_matches('/').replace('/', "_")));
        }
    }
}
