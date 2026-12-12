//! pull_all / pull_oracle / pull_feed / pull_input / pull_ppt / pull_requests / pull_transporters.
//! Same endpoints, same read-only methods, same data/*.json files. Err = the Python script exited non-zero.

use crate::env;
use crate::jstream::{each_in, summarize, Sum};
use crate::pyfmt::*;
use crate::sync::Ctx;
use std::fs;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

pub const BASE: &str = "https://laser-sfg.duckdns.org";

fn data_dir(ctx: &Ctx) -> PathBuf {
    let d = ctx.root.join("data");
    let _ = fs::create_dir_all(&d);
    d
}

async fn send(req: reqwest::RequestBuilder) -> Result<reqwest::Response, String> {
    req.send().await.and_then(|r| r.error_for_status()).map_err(es)
}

/// Stream the body to `tmp` chunk by chunk (removed again on failure).
async fn download(req: reqwest::RequestBuilder, tmp: &Path) -> Result<u64, String> {
    let mut r = send(req).await?;
    let res: Result<u64, String> = async {
        let mut f = BufWriter::new(fs::File::create(tmp).map_err(es)?);
        let mut n = 0u64;
        while let Some(c) = r.chunk().await.map_err(es)? {
            f.write_all(&c).map_err(es)?;
            n += c.len() as u64;
        }
        f.flush().map_err(es)?;
        Ok(n)
    }
    .await;
    if res.is_err() {
        let _ = fs::remove_file(tmp);
    }
    res
}

fn tmp_of(path: &Path) -> PathBuf {
    PathBuf::from(format!("{}.tmp", path.display()))
}

/// Stream the body to `path` (via a temp file, so a failed pull keeps the last good copy).
async fn to_file(req: reqwest::RequestBuilder, path: &Path) -> Result<u64, String> {
    let tmp = tmp_of(path);
    let n = download(req, &tmp).await?;
    fs::rename(&tmp, path).map(|_| n).map_err(es)
}

async fn body(req: reqwest::RequestBuilder) -> Result<bytes::Bytes, String> {
    send(req).await?.bytes().await.map_err(es)
}

fn utf8(b: &[u8]) -> Result<&str, String> {
    std::str::from_utf8(b).map_err(es)
}

fn wanted_paths(root: &Path) -> Result<Vec<String>, String> {
    let mut rd = csv::Reader::from_path(root.join("audit-report.csv")).map_err(es)?;
    let h = rd.headers().map_err(es)?.clone();
    let col = |n: &str| h.iter().position(|x| x == n).ok_or(format!("KeyError: '{n}'"));
    let (ie, iv) = (col("endpoint")?, col("verdict")?);
    let mut out = Vec::new();
    for rec in rd.records() {
        let rec = rec.map_err(es)?;
        if matches!(rec.get(iv), Some("EXPOSED" | "protected")) {
            out.push(rec.get(ie).unwrap_or("").to_string());
        }
    }
    Ok(out)
}

// Grid-production sheet: not in the audit list, pulled as a fixed id -> clean table name.
// shortcut: sheet ids hardcoded; if the grid's sheet id changes on the main app, update it here.
const EXTRA: [(&str, &str); 4] = [
    ("/workongrid-sheet/vWFrNDH5", "grid_production"),
    ("/workongrid-sheet/jTNJBPz8", "store_issue"),
    ("/workongrid-sheet/kFQrUwQ6", "transfer"),
    ("/workongrid-sheet/VcITiYr8", "breakdown"),
];

/// pull_all.py. Its per-endpoint CSV is skipped: gen_tables rewrites every CSV that is used.
pub async fn pull_all(ctx: &mut Ctx) -> Result<(), String> {
    if ctx.token.is_empty() {
        return Err("ERROR: SFG_TOKEN not set. Protected endpoints need it; aborting so no \
                    auth-error pages get saved as data. Set it and re-run."
            .into());
    }
    let mut targets: Vec<(String, String)> = wanted_paths(&ctx.root)?
        .into_iter()
        .map(|p| {
            let n = p.trim_matches('/').replace('/', "_");
            (p, n)
        })
        .collect();
    targets.extend(EXTRA.iter().map(|(p, n)| (p.to_string(), n.to_string())));
    let out = data_dir(ctx);
    for (path, name) in targets {
        let req = ctx.http.get(format!("{BASE}{path}")).header("x-auth-token", &ctx.token);
        match to_file(req, &out.join(format!("{name}.json"))).await {
            Ok(n) => ctx.log.line(format!("OK   {path:<28} {} B", commas(n))),
            Err(e) => ctx.log.line(format!("SKIP {path}: {e}")),
        }
    }
    ctx.log.line(format!("\nSaved to {}", out.display()));
    Ok(())
}

fn no_token(script: &str) -> String {
    format!("ERROR: no token. Run:  py {script} <TOKEN>")
}

/// pull_oracle.py: run every saved query from the live catalog (POST /oracle/execute only).
pub async fn pull_oracle(ctx: &mut Ctx) -> Result<(), String> {
    if ctx.token.is_empty() {
        return Err(no_token("pull_oracle.py"));
    }
    let out = data_dir(ctx);
    let cat = body(ctx.http.get(format!("{BASE}/oracle/queries")).header("x-auth-token", &ctx.token)).await?;
    let cat_root = parse(utf8(&cat)?).ok_or("catalog is not valid JSON")?;
    let queries = obj(cat_root)
        .and_then(|o| o.get("queries").copied())
        .and_then(arr)
        .ok_or("KeyError: 'queries'")?;
    ctx.log.line(format!("{} queries in catalog\n", queries.len()));

    // Only ids taken from the live catalog are ever executed.
    for q in queries {
        let Some(qo) = obj(q) else { continue };
        let field = |k: &str| qo.get(k).map(|r| to_j(r)).unwrap_or(J::Null);
        let id = field("id");
        let qid = if truthy(&id) { id } else { field("query_id") };
        let mut params = Vec::new();
        if let Some(ps) = qo.get("params").and_then(|p| arr(p)) {
            for p in ps {
                let Some(po) = obj(p) else { continue };
                let Some(name) = po.get("name") else { continue };
                let key = match to_j(name) {
                    J::Str(s) => s,
                    other => dumps(&other, None, false, PY),
                };
                upsert(&mut params, &key, po.get("default").map(|d| to_j(d)).unwrap_or(J::Str(String::new())));
            }
        }
        let req_body = dumps(
            &J::Obj(vec![
                ("query_id".into(), qid.clone()),
                ("params".into(), J::Obj(params)),
                ("force_refresh".into(), J::Bool(false)),
            ]),
            None, true, PY,
        );
        let qs = py_str(&qid);
        if crate::load::DROPPED.contains(&crate::load::ident(&format!("oracle_{qs}")).as_str()) {
            continue;
        }
        let req = ctx.http.post(format!("{BASE}/oracle/execute"))
            .header("x-auth-token", &ctx.token)
            .header("Content-Type", "application/json")
            .body(req_body);
        // Response goes to disk and is read back as a stream: never held whole in memory.
        let tmp = out.join("oracle_response.tmp");
        if let Err(e) = download(req, &tmp).await {
            ctx.log.line(format!("SKIP {qs:<26} {}", take_chars(&e, 70)));
            continue;
        }
        let res = write_oracle(&tmp, &out, &qid, &qs);
        let _ = fs::remove_file(&tmp);
        let (nrows, ncols) = match res {
            Ok(v) => v,
            Err(e) => {
                ctx.log.line(format!("SKIP {qs:<26} {}", take_chars(&e, 70)));
                continue;
            }
        };
        ctx.log.line(format!("OK   {qs:<26} {nrows:>6} rows | {ncols} cols"));
    }
    ctx.log.line(format!("\nSaved to {}", out.display()));
    Ok(())
}

/// data/oracle_<id>.json = {query_id, query_name, columns, rows, count}, rows copied one at a time.
fn write_oracle(tmp: &Path, out: &Path, qid: &J, qs: &str) -> Result<(usize, usize), String> {
    let s = summarize(tmp).ok_or("invalid JSON response")?;
    if !matches!(s, Sum::Obj { .. }) {
        return Err("response is not an object".into());
    }
    let nrows = match s.field("rows") {
        None => 0,
        Some(Sum::List { len, .. }) => *len,
        Some(_) => return Err("rows is not a list".into()),
    };
    let dump = |j: &J| dumps(j, None, false, PY);
    let as_j = |v: &Sum| match v {
        Sum::List { items, .. } => J::Arr(items.clone()),
        other => other.scalar(),
    };
    let ncols = match s.field("columns") {
        Some(Sum::List { len, .. }) => *len,
        _ => 0,
    };
    let qid_json = dump(qid);
    let name = s.field("query_name").map(|v| dump(&as_j(v))).unwrap_or_else(|| qid_json.clone());
    let cols = s.field("columns").map(|v| dump(&as_j(v))).unwrap_or_else(|| "[]".into());
    let count = s.field("count").map(|v| dump(&as_j(v))).unwrap_or_else(|| nrows.to_string());
    let safe: String = qs.chars().map(|c| if c.is_alphanumeric() || c == '-' || c == '_' { c } else { '_' }).collect();
    let mut f = BufWriter::new(fs::File::create(out.join(format!("oracle_{safe}.json"))).map_err(es)?);
    write!(f, "{{\"query_id\": {qid_json}, \"query_name\": {name}, \"columns\": {cols}, \"rows\": [").map_err(es)?;
    let mut first = true;
    each_in(tmp, &["rows"], |r| {
        if !first {
            f.write_all(b", ").map_err(es)?;
        }
        first = false;
        f.write_all(r.get().as_bytes()).map_err(es)
    })?;
    write!(f, "], \"count\": {count}}}").map_err(es)?;
    f.flush().map_err(es)?;
    Ok((nrows, ncols))
}

const VARIANTS: [(&str, &[(&str, &str)]); 5] = [
    ("feed.json", &[]),
    ("feed_eqpt_master.json", &[("tab", "EQPT_MASTER")]),
    ("feed_sfg_level_master.json", &[("tab", "SFG LEVEL MASTER MANUAL")]),
    ("feed_team_manpower.json", &[("tab", "TEAM MASTER_MANPOWER")]),
    ("feed_mc_status_inputs.json", &[("action", "list_mc_status_inputs")]),
];

fn params_repr(p: &[(&str, &str)]) -> String {
    if p.is_empty() {
        return "(base)".into();
    }
    repr(&J::Obj(p.iter().map(|(k, v)| (k.to_string(), J::Str(v.to_string()))).collect()))
}

/// pull_feed.py
pub async fn pull_feed(ctx: &mut Ctx) -> Result<(), String> {
    if ctx.token.is_empty() {
        return Err(no_token("pull_feed.py"));
    }
    let out = data_dir(ctx);
    for (fname, params) in VARIANTS {
        let req = ctx.http.get(format!("{BASE}/feed")).query(params).header("x-auth-token", &ctx.token);
        match to_file(req, &out.join(fname)).await {
            Ok(n) => ctx.log.line(format!("OK   /feed {:<42} {:>9} B -> data/{fname}", params_repr(params), commas(n))),
            Err(e) => ctx.log.line(format!("SKIP /feed {}: {e}", params_repr(params))),
        }
    }
    Ok(())
}

const ACTIONS: [(&str, &str); 3] = [
    ("list", "input_api.json"),
    ("list_bal_insp_inputs", "input_api_bal_insp.json"),
    ("list_users", "input_api_users.json"), // super-admin only
];

/// pull_input.py: LIST-style reads only.
pub async fn pull_input(ctx: &mut Ctx) -> Result<(), String> {
    if ctx.token.is_empty() {
        return Err(no_token("pull_input.py"));
    }
    let out = data_dir(ctx);
    for (action, fname) in ACTIONS {
        let req = ctx.http.get(format!("{BASE}/input-api")).query(&[("action", action)]).header("x-auth-token", &ctx.token);
        let dest = out.join(fname);
        let tmp = tmp_of(&dest);
        if let Err(e) = download(req, &tmp).await {
            ctx.log.line(format!("SKIP input-api {action}: {e}"));
            continue;
        }
        let Some(j) = summarize(&tmp) else {
            let _ = fs::remove_file(&tmp);
            ctx.log.line(format!("SKIP input-api {action}: invalid JSON"));
            continue;
        };
        if j.field("status").map(Sum::scalar) == Some(J::Str("error".into())) {
            let _ = fs::remove_file(&tmp);
            let msg = j.field("message").map(Sum::scalar).unwrap_or(J::Null);
            ctx.log.line(format!("GATED input-api {action}: {}  (need super-admin token)", py_str(&msg)));
            continue;
        }
        fs::rename(&tmp, &dest).map_err(es)?;
        if !matches!(j, Sum::Obj { .. }) {
            return Err(format!("AttributeError: input-api {action} response is not an object"));
        }
        let n = ["records", "users", "rows"]
            .iter()
            .filter_map(|k| j.field(k))
            .find(|v| v.truthy())
            .map_or(0, |v| match v {
                Sum::List { len, .. } | Sum::Obj { len, .. } => *len,
                _ => 0,
            });
        ctx.log.line(format!("OK   input-api {action:<22} {} rows -> data/{fname}", commas(n)));
    }
    Ok(())
}

/// pull_ppt.py: GET /ppt/data only (never /ppt/rebuild). A failure stops the run, as in Python.
pub async fn pull_ppt(ctx: &mut Ctx) -> Result<(), String> {
    if ctx.token.is_empty() {
        return Err(no_token("pull_ppt.py"));
    }
    let out = data_dir(ctx);
    let req = ctx.http.get(format!("{BASE}/ppt/data")).header("x-auth-token", &ctx.token);
    let n = to_file(req, &out.join("ppt_data.json")).await.map_err(|e| format!("SKIP /ppt/data: {e}"))?;
    ctx.log.line(format!("OK   /ppt/data   {} B -> data/ppt_data.json", commas(n)));
    Ok(())
}

const REQ_PATHS: [&str; 4] = ["/request-for-offer", "/request-prod-order", "/request-po-approval", "/req-mc-erp-date"];

/// pull_requests.py: bare GET only, never POST/DELETE.
pub async fn pull_requests(ctx: &mut Ctx) -> Result<(), String> {
    if ctx.token.is_empty() {
        return Err(no_token("pull_requests.py"));
    }
    let out = data_dir(ctx);
    for p in REQ_PATHS {
        let name = p.trim_matches('/').replace('/', "_");
        let dest = out.join(format!("{name}.json"));
        if let Err(e) = to_file(ctx.http.get(format!("{BASE}{p}")).header("x-auth-token", &ctx.token), &dest).await {
            ctx.log.line(format!("SKIP {p}: {e}"));
            continue;
        }
        let n = match summarize(&dest).as_ref().and_then(|s| s.field("rows")) {
            Some(Sum::List { len, .. }) => *len,
            _ => 0,
        };
        ctx.log.line(format!("OK   {p:<22} {n} rows -> data/{name}.json"));
    }
    Ok(())
}

const SHEET_ID: &str = "1LU3TUiFCP0RhHYSYrMook8tPmQ6PeNqX_vS7FENh_R0";
const GID: &str = "1512051300"; // tab "Tranporter Master" (resolved by id, not name)
const TOKEN_URI: &str = "https://oauth2.googleapis.com/token";

#[derive(serde::Serialize)]
struct Claims<'a> {
    iss: &'a str,
    scope: &'a str,
    aud: &'a str,
    iat: i64,
    exp: i64,
}

/// Service-account access token: this repo's env first, else gmd's .env (dev fallback).
async fn google_token(ctx: &Ctx) -> Result<String, String> {
    let pick = |a: &str, b: &str| env::get(a).or_else(|| env::get(b));
    let mut email = pick("GOOGLE_SERVICE_ACCOUNT_EMAIL", "GDRIVE_CLIENT_EMAIL");
    let mut key = pick("GOOGLE_PRIVATE_KEY", "GDRIVE_PRIVATE_KEY");
    if email.is_none() || key.is_none() {
        let g = env::file(&ctx.root.join("..").join("gmd-quotation-process").join("apps").join("gmd-quotation-process").join(".env"));
        let gp = |a: &str, b: &str| g.get(a).or(g.get(b)).filter(|v| !v.is_empty()).cloned();
        email = email.or_else(|| gp("GOOGLE_SERVICE_ACCOUNT_EMAIL", "GDRIVE_CLIENT_EMAIL"));
        key = key.or_else(|| gp("GOOGLE_PRIVATE_KEY", "GDRIVE_PRIVATE_KEY"));
    }
    let (Some(email), Some(key)) = (email, key) else {
        return Err("ERROR: no Google service-account creds (GOOGLE_SERVICE_ACCOUNT_EMAIL / \
                    GOOGLE_PRIVATE_KEY in .env, or gmd's .env)."
            .into());
    };
    let key = key.replace("\\n", "\n");
    let now = chrono::Utc::now().timestamp();
    let claims = Claims {
        iss: &email,
        scope: "https://www.googleapis.com/auth/spreadsheets.readonly",
        aud: TOKEN_URI,
        iat: now,
        exp: now + 3600,
    };
    let enc = jsonwebtoken::EncodingKey::from_rsa_pem(key.as_bytes()).map_err(es)?;
    let jwt = jsonwebtoken::encode(&jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256), &claims, &enc).map_err(es)?;
    let b = body(ctx.http.post(TOKEN_URI).form(&[
        ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
        ("assertion", &jwt),
    ]))
    .await?;
    let v: serde_json::Value = serde_json::from_slice(&b).map_err(es)?;
    v["access_token"].as_str().map(str::to_string).ok_or("no access_token in Google response".into())
}

async fn sheet_get(ctx: &Ctx, url: &str, token: &str) -> Result<J, String> {
    let r = ctx.http.get(url).bearer_auth(token).send().await.map_err(es)?;
    if r.status().as_u16() == 403 {
        let t = r.text().await.unwrap_or_default();
        return Err(format!(
            "ERROR 403: the service account cannot read this sheet. Share it (Viewer) with the \
             service-account email, then re-run.\n{}",
            take_chars(&t, 200)
        ));
    }
    let b = r.error_for_status().map_err(es)?.bytes().await.map_err(es)?;
    Ok(to_j(parse(utf8(&b)?).ok_or("invalid JSON from Google")?))
}

/// urllib.parse.quote(s, safe="")
fn quote(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' | b'~' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// pull_transporters.py: Transporter Master tab -> data/transporter_master.json (+ PAN from GSTIN).
pub async fn pull_transporters(ctx: &mut Ctx) -> Result<(), String> {
    let out = data_dir(ctx);
    let token = google_token(ctx).await?;
    let base = format!("https://sheets.googleapis.com/v4/spreadsheets/{SHEET_ID}");
    let meta = sheet_get(ctx, &format!("{base}?fields=sheets.properties(sheetId,title)"), &token).await?;
    let sheets = match get(&meta, "sheets") {
        Some(J::Arr(v)) => v.clone(),
        _ => return Err("KeyError: 'sheets'".into()),
    };
    let title = sheets
        .iter()
        .filter_map(|s| get(s, "properties"))
        .find(|p| get(p, "sheetId") == Some(&J::Int(GID.into())))
        .and_then(|p| get(p, "title"))
        .map(py_str)
        .ok_or(format!("ERROR: no tab with gid {GID} in the sheet."))?;
    let rng = quote(&format!("'{title}'!A:Z"));
    let vals = sheet_get(ctx, &format!("{base}/values/{rng}?valueRenderOption=UNFORMATTED_VALUE"), &token).await?;
    let grid: Vec<Vec<J>> = match get(&vals, "values") {
        Some(J::Arr(v)) => v.iter().map(|r| if let J::Arr(c) = r { c.clone() } else { vec![] }).collect(),
        _ => vec![],
    };
    if grid.len() < 2 {
        return Err(format!("ERROR: tab '{title}' returned no data rows."));
    }
    let header: Vec<String> = grid[0].iter().map(|h| py_str(h).trim().to_string()).collect();
    let has_gst = header.iter().any(|h| h == "GSTINNO");
    let mut rows = Vec::new();
    for raw in &grid[1..] {
        let mut row = Vec::new();
        for (i, h) in header.iter().enumerate() {
            upsert(&mut row, h, raw.get(i).cloned().unwrap_or(J::Str(String::new())));
        }
        let gst = if has_gst {
            let v = J::Obj(row.clone());
            py_str(get(&v, "GSTINNO").unwrap_or(&J::Str(String::new()))).trim().to_string()
        } else {
            String::new()
        };
        let pan = if gst.chars().count() == 15 { gst.chars().skip(2).take(10).collect() } else { String::new() };
        upsert(&mut row, "PAN", J::Str(pan));
        rows.push(J::Obj(row));
    }
    if header.is_empty() || rows.is_empty() {
        return Err("AssertionError: empty header or no rows".into());
    }
    let named = rows
        .iter()
        .filter(|r| !py_str(get(r, "ACC NAME").unwrap_or(&J::Str(String::new()))).trim().is_empty())
        .count();
    let with_pan = rows.iter().filter(|r| get(r, "PAN").is_some_and(truthy)).count();
    let n = rows.len();
    fs::write(out.join("transporter_master.json"), dumps(&J::Arr(rows), None, false, PY)).map_err(es)?;
    ctx.log.line(format!(
        "OK   tab '{title}': {n} transporters ({named} named), {with_pan} with PAN -> data/transporter_master.json"
    ));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn oracle_record_matches_python_shape() {
        let d = std::env::temp_dir().join("pre_rust_oracle_test");
        let _ = fs::create_dir_all(&d);
        let tmp = d.join("resp.tmp");
        fs::write(&tmp, r#"{"query_name": "Q ₹", "columns": ["A", "B"], "rows": [{"A": 1, "B": "x"}, [2, null]], "extra": {"big": [1, 2, 3]}}"#).unwrap();
        let (n, c) = write_oracle(&tmp, &d, &J::Str("Q/1".into()), "Q/1").unwrap();
        assert_eq!((n, c), (2, 2));
        let got = fs::read_to_string(d.join("oracle_Q_1.json")).unwrap();
        assert_eq!(got, r#"{"query_id": "Q/1", "query_name": "Q ₹", "columns": ["A", "B"], "rows": [{"A": 1, "B": "x"}, [2, null]], "count": 2}"#);
        let _ = fs::remove_dir_all(&d);
    }
}
