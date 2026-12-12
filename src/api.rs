//! api.py + schedular_function/router.py: same port (8090), same routes, same JSON.
//!
//!   GET  /                          list of tables (name, rows, last load, url)
//!   GET  /{table}?limit=&offset=    rows of the latest sync as a JSON array (streamed)
//!                                   &time=<datetime> reads the latest sync at or before it (kept 2 days;
//!                                   no offset = IST), 404 if none
//!   GET  /load-splits, /ed-prod/sums   cached non-tabular JSON
//!   GET  /api/scheduler/sfg-sync    credential probe only
//!   POST /api/scheduler/sfg-sync    runs the full sync, returns the result

use crate::env;
use crate::load::q;
use crate::pyfmt::{compact, dumps, json_str, J, COMPACT};
use crate::sync::{self, JOB};
use axum::body::Body;
use axum::extract::{Path as UrlPath, RawQuery, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use bytes::Bytes;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use futures_util::StreamExt;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio_postgres::types::ToSql;
use tokio_postgres::NoTls;

const SCHEMA: &str = "sfg";
// Kept in the DB but NOT served over the API (individual-employee data).
// shortcut: explicit denylist; if employee tables churn, switch to a prefix/marker rule.
const HIDDEN: [&str; 1] = ["oracle_1151486d"];
const API_KEY_ENV: &str = "SFG_SYNC_API_KEY";

#[derive(Clone)]
struct St {
    pool: Pool,
    tables: Arc<Mutex<(Option<Instant>, HashMap<String, bool>)>>,
    root: Arc<PathBuf>,
}

fn json(status: u16, body: impl Into<Body>) -> Response {
    (StatusCode::from_u16(status).unwrap(), [(header::CONTENT_TYPE, "application/json")], body.into()).into_response()
}

fn detail(status: u16, msg: &str) -> Response {
    let mut s = String::from("{\"detail\":");
    json_str(&mut s, msg, false);
    s.push('}');
    json(status, s)
}

fn fail(e: impl std::fmt::Display) -> Response {
    eprintln!("ERROR {e}");
    (StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error").into_response()
}

pub async fn serve(root: PathBuf) -> Result<(), String> {
    let url = env::get("DATABASE_URL").ok_or("DATABASE_URL not set (put it in .env).")?;
    let cfg: tokio_postgres::Config = url.parse().map_err(|e| format!("bad DATABASE_URL: {e}"))?;
    let mgr = Manager::from_config(cfg, NoTls, ManagerConfig { recycling_method: RecyclingMethod::Fast });
    let pool = Pool::builder(mgr).max_size(10).build().map_err(|e| e.to_string())?;
    let st = St { pool, tables: Arc::new(Mutex::new((None, HashMap::new()))), root: Arc::new(root) };
    let app = Router::new()
        .route("/", get(index))
        .route("/api/scheduler/sfg-sync", get(probe).post(run))
        // Declared alongside /{table}; static paths win, so these are never read as table names.
        .route("/load-splits", get(|s: State<St>| cached(s, "/load-splits")))
        .route("/ed-prod/sums", get(|s: State<St>| cached(s, "/ed-prod/sums")))
        .route("/{table}", get(table))
        .fallback(|| async { detail(404, "Not Found") })
        .method_not_allowed_fallback(|| async { detail(405, "Method Not Allowed") })
        .with_state(st);
    let l = tokio::net::TcpListener::bind("0.0.0.0:8090").await.map_err(|e| e.to_string())?;
    println!("listening on 0.0.0.0:8090");
    axum::serve(l, app).await.map_err(|e| e.to_string())
}

/// Python isoformat() of a timestamptz, built in SQL.
const ISO: &str = "to_char(s.loaded_at, 'YYYY-MM-DD\"T\"HH24:MI:SS') || \
    CASE WHEN extract(microseconds FROM s.loaded_at)::bigint % 1000000 = 0 THEN '' \
         ELSE to_char(s.loaded_at, '.US') END || to_char(s.loaded_at, 'TZH:TZM')";

async fn index(State(s): State<St>) -> Response {
    let sql = format!(
        "SELECT coalesce(json_agg(json_build_object(
                'table_name', t.table_name, 'friendly_name', s.friendly_name, 'rows', s.rows,
                'loaded_at', {ISO}, 'url', '/' || t.table_name) ORDER BY t.table_name), '[]'::json)::text,
                count(*)
           FROM information_schema.tables t
           LEFT JOIN LATERAL (
               SELECT friendly_name, rows, loaded_at FROM sfg.sync_log
               WHERE table_name = t.table_name ORDER BY loaded_at DESC LIMIT 1
           ) s ON true
           WHERE t.table_schema::text = $1::text AND t.table_name::text <> 'sync_log'
                 AND t.table_name::text <> ALL($2::text[])"
    );
    let res = async {
        let c = s.pool.get().await.map_err(|e| e.to_string())?;
        let hidden: Vec<&str> = HIDDEN.to_vec();
        c.query_one(&sql, &[&SCHEMA, &hidden]).await.map_err(|e| e.to_string())
    }
    .await;
    match res {
        Ok(row) => {
            let tables: String = row.get(0);
            let n: i64 = row.get(1);
            json(200, format!("{{\"schema\":\"{SCHEMA}\",\"count\":{n},\"tables\":{}}}", compact(&tables)))
        }
        Err(e) => fail(e),
    }
}

/// Table names in the sfg schema -> whether the table has `synced_at` (data tables do;
/// sync_log/json_cache don't). Cached 60s so a refresh's new tables still appear.
async fn table_info(s: &St, name: &str) -> Result<Option<bool>, String> {
    {
        let g = s.tables.lock().unwrap();
        if g.0.is_some_and(|t| t.elapsed() <= Duration::from_secs(60)) {
            return Ok(g.1.get(name).copied());
        }
    }
    let c = s.pool.get().await.map_err(|e| e.to_string())?;
    let rows = c
        .query(
            "SELECT t.table_name::text, EXISTS (SELECT 1 FROM information_schema.columns c \
                 WHERE c.table_schema = t.table_schema AND c.table_name = t.table_name \
                 AND c.column_name::text = 'synced_at') \
             FROM information_schema.tables t WHERE t.table_schema::text=$1::text",
            &[&SCHEMA],
        )
        .await
        .map_err(|e| e.to_string())?;
    let map: HashMap<String, bool> = rows
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, bool>(1)))
        .filter(|(t, _)| !HIDDEN.contains(&t.as_str()))
        .collect();
    let found = map.get(name).copied();
    *s.tables.lock().unwrap() = (Some(Instant::now()), map);
    Ok(found)
}

/// FastAPI's limit/offset validation, with its 422 error shape.
fn paging(q: Option<&str>) -> Result<(i64, i64, Option<String>), Response> {
    let (mut limit, mut offset, mut time) = (None, None, None);
    for (k, v) in form_urlencoded::parse(q.unwrap_or("").as_bytes()) {
        match &*k {
            "limit" => limit = Some(v.into_owned()),
            "offset" => offset = Some(v.into_owned()),
            "time" => time = Some(v.into_owned()),
            _ => {}
        }
    }
    let mut errs = Vec::new();
    let mut check = |name: &str, raw: Option<String>, default: i64, ge: i64, le: Option<i64>| -> i64 {
        let Some(raw) = raw else { return default };
        let base = |t: &str, msg: String| {
            vec![
                ("type".to_string(), J::Str(t.into())),
                ("loc".into(), J::Arr(vec![J::Str("query".into()), J::Str(name.into())])),
                ("msg".into(), J::Str(msg)),
                ("input".into(), J::Str(raw.clone())),
            ]
        };
        match raw.trim().parse::<i64>() {
            Err(_) => errs.push(J::Obj(base("int_parsing", "Input should be a valid integer, unable to parse string as an integer".into()))),
            Ok(n) if n < ge => {
                let mut e = base("greater_than_equal", format!("Input should be greater than or equal to {ge}"));
                e.push(("ctx".into(), J::Obj(vec![("ge".into(), J::Int(ge.to_string()))])));
                errs.push(J::Obj(e));
            }
            Ok(n) if le.is_some_and(|le| n > le) => {
                let le = le.unwrap();
                let mut e = base("less_than_equal", format!("Input should be less than or equal to {le}"));
                e.push(("ctx".into(), J::Obj(vec![("le".into(), J::Int(le.to_string()))])));
                errs.push(J::Obj(e));
            }
            Ok(n) => return n,
        }
        default
    };
    let l = check("limit", limit, 1000, 1, Some(100000));
    let o = check("offset", offset, 0, 0, None);
    let time = time.and_then(|raw| {
        let t = parse_time(&raw);
        if t.is_none() {
            errs.push(J::Obj(vec![
                ("type".into(), J::Str("datetime_parsing".into())),
                ("loc".into(), J::Arr(vec![J::Str("query".into()), J::Str("time".into())])),
                ("msg".into(), J::Str("Input should be a valid datetime, e.g. 2026-12-12T07:10 (IST) or 2026-12-12T07:10:00+05:30".into())),
                ("input".into(), J::Str(raw)),
            ]));
        }
        t
    });
    if errs.is_empty() {
        Ok((l, o, time))
    } else {
        Err(json(422, dumps(&J::Obj(vec![("detail".into(), J::Arr(errs))]), None, false, COMPACT)))
    }
}

/// `time` as RFC 3339. Accepts an offset (an unencoded "+05:30" arrives as " 05:30") or none = IST.
fn parse_time(raw: &str) -> Option<String> {
    let raw = raw.trim();
    if let Ok(t) = chrono::DateTime::parse_from_rfc3339(&raw.replace(' ', "+")) {
        return Some(t.to_rfc3339());
    }
    let ist = chrono::FixedOffset::east_opt(5 * 3600 + 1800)?;
    ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M"]
        .iter()
        .find_map(|f| chrono::NaiveDateTime::parse_from_str(raw, f).ok())
        .and_then(|n| n.and_local_timezone(ist).single())
        .map(|t| t.to_rfc3339())
}

/// Rows of one table as a JSON array, streamed row by row (never the whole page in memory).
/// Data tables return the latest sync, or with ?time= the latest sync at or before it.
async fn table(State(s): State<St>, UrlPath(name): UrlPath<String>, RawQuery(qs): RawQuery) -> Response {
    let (limit, offset, time) = match paging(qs.as_deref()) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let versioned = match table_info(&s, &name).await {
        Ok(Some(v)) => v,
        Ok(None) => return detail(404, &format!("No such table: {name}")),
        Err(e) => return fail(e),
    };
    let client = match s.pool.get().await {
        Ok(c) => c,
        Err(e) => return fail(e),
    };
    let t = format!("{}.{}", q(SCHEMA), q(&name));
    // Resolve ?time= to that sync's exact synced_at first, so "no sync that old" is a 404, not [].
    let synced_at = match (versioned, &time) {
        (true, Some(ts)) => {
            let sql = format!("SELECT max(synced_at)::text FROM {t} WHERE synced_at <= $1::text::timestamptz");
            match client.query_one(&sql, &[ts]).await {
                Ok(r) => match r.get::<_, Option<String>>(0) {
                    Some(v) => Some(v),
                    None => return detail(404, &format!("No sync of {name} at or before {ts}")),
                },
                Err(e) => return fail(e),
            }
        }
        _ => None,
    };
    let filter = match (versioned, &synced_at) {
        (false, _) => String::new(),
        (true, Some(_)) => "WHERE synced_at = $3::text::timestamptz".into(),
        (true, None) => format!("WHERE synced_at = (SELECT max(synced_at) FROM {t})"),
    };
    let sql = format!("SELECT row_to_json(t)::text FROM (SELECT * FROM {t} {filter} LIMIT $1 OFFSET $2) t");
    let mut params: Vec<&(dyn ToSql + Sync)> = vec![&limit, &offset];
    if versioned {
        if let Some(ts) = &synced_at {
            params.push(ts);
        }
    }
    let rows = match client.query_raw(&sql, params).await {
        Ok(r) => Box::pin(r),
        Err(e) => return fail(e),
    };
    // state: 0 = before "[", 1 = first row, 2 = later rows, 3 = done
    let stream = futures_util::stream::unfold((Some(client), rows, 0u8), |(c, mut rows, st)| async move {
        match st {
            0 => Some((Ok(Bytes::from_static(b"[")), (c, rows, 1))),
            1 | 2 => match rows.next().await {
                Some(Ok(row)) => {
                    let mut out = if st == 2 { String::from(",") } else { String::new() };
                    out.push_str(&compact(row.get::<_, &str>(0)));
                    Some((Ok(Bytes::from(out)), (c, rows, 2)))
                }
                Some(Err(e)) => Some((Err(std::io::Error::other(e)), (c, rows, 3))),
                None => Some((Ok(Bytes::from_static(b"]")), (None, rows, 3))),
            },
            _ => None,
        }
    });
    json(200, Body::from_stream(stream))
}

/// Stored body for a non-tabular endpoint mirrored into sfg.json_cache.
async fn cached(State(s): State<St>, path: &'static str) -> Response {
    let res = async {
        let c = s.pool.get().await.map_err(|e| e.to_string())?;
        c.query_opt("SELECT data::text FROM sfg.json_cache WHERE path=$1", &[&path]).await.map_err(|e| e.to_string())
    }
    .await;
    match res {
        Ok(Some(row)) => json(200, row.get::<_, Option<String>>(0).map_or("null".into(), |t| compact(&t))),
        Ok(None) => detail(404, &format!("No cached data for {path}")),
        Err(e) => fail(e),
    }
}

fn err_body(status: u16, msg: &str) -> Response {
    json(status, dumps(&J::Obj(vec![("success".into(), J::Bool(false)), ("error".into(), J::Str(msg.into()))]), None, false, COMPACT))
}

/// None when authorized; else 503 (key not configured, fails closed) or 401 (bad key).
fn auth(h: &HeaderMap) -> Option<Response> {
    let expected = env::get(API_KEY_ENV).unwrap_or_default().trim().to_string();
    if expected.is_empty() {
        return Some(err_body(503, &format!("{API_KEY_ENV} not configured on server")));
    }
    let provided = h.get("x-api-key").map(|v| v.as_bytes()).unwrap_or(b"");
    let sha = |b: &[u8]| ring::digest::digest(&ring::digest::SHA256, b);
    let (a, b) = (sha(provided), sha(expected.as_bytes()));
    // timing-safe compare of equal-length digests
    let diff = a.as_ref().iter().zip(b.as_ref()).fold(0u8, |acc, (x, y)| acc | (x ^ y));
    (diff != 0).then(|| err_body(401, "Invalid or missing x-api-key"))
}

async fn probe(h: HeaderMap) -> Response {
    auth(&h).unwrap_or_else(|| json(200, format!("{{\"auth\":\"ok\",\"job\":\"{JOB}\"}}")))
}

async fn run(State(s): State<St>, h: HeaderMap) -> Response {
    if let Some(bad) = auth(&h) {
        return bad;
    }
    // Own task: the run finishes even if the caller disconnects (as the Python thread did).
    let root = (*s.root).clone();
    match tokio::spawn(sync::run_sfg_sync(root)).await {
        Ok(Some(r)) => json(200, dumps(&r, None, false, COMPACT)),
        Ok(None) => err_body(409, &format!("Job \"{JOB}\" is already running.")),
        Err(e) => err_body(500, &e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::parse_time;
    #[test]
    fn time_param() {
        assert_eq!(parse_time("2026-12-12T07:10").as_deref(), Some("2026-12-12T07:10:00+05:30"));
        assert_eq!(parse_time("2026-12-12 07:10:30").as_deref(), Some("2026-12-12T07:10:30+05:30"));
        assert_eq!(parse_time("2026-12-12T01:40:00Z").as_deref(), Some("2026-12-12T01:40:00+00:00"));
        assert_eq!(parse_time("2026-12-12T07:10:00 05:30").as_deref(), Some("2026-12-12T07:10:00+05:30"));
        assert_eq!(parse_time("yesterday"), None);
    }
}
