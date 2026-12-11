//! gen_tables.py: every data/*.json -> data/<stem>.csv + tables_manifest.json.
//! Files are streamed: only one row is in memory at a time (each file is read 2-3 times).

use crate::jstream::{each_entry_in, each_in, summarize, Sum};
use crate::pyfmt::*;
use crate::sync::Log;
use serde_json::value::RawValue;
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;

/// One manifest entry; `header` is the CSV header row load_db needs.
pub struct Entry {
    pub file: String,
    pub name: String,
    pub rows: usize,
    pub cols: usize,
    pub header: Vec<String>,
}

// friendlier names for the sidebar (fallback = filename)
const NAMES: &[(&str, &str)] = &[
    ("rm-rank-master", "RM Rank Master"), ("mc-stuck-list", "MC Stuck List"),
    ("hedging-requests", "Hedging Requests"), ("hedging-notifications", "Hedging Notifications"),
    ("prod-done-month", "Production Done (Month)"), ("att-cost-master", "Attendance Cost Master"),
    ("mss-category-capacity", "Category Capacity"), ("khg_roster", "KHG Roster"),
    ("khg_devices", "KHG Devices"), ("stock-recon_counts", "Stock Recon Counts"),
    ("dead-stock-api", "Dead Stock"), ("workongrid-data", "Work-on-Grid (Invoices)"),
    ("grid_production", "Grid Production"),
    ("store_issue", "Work-on-Grid (Store Issue)"), ("transfer", "Work-on-Grid (Transfer)"),
    ("breakdown", "Work-on-Grid (Breakdown)"),
    ("bal-mc-closure-inputs", "MC Closure Inputs"), ("bal-mc-drum-planning", "MC Drum Planning"),
    ("bal-mc-sample-entry", "MC Sample Entry"), ("bal-offer-closure", "Offer Closure"),
    ("bal-prod-closure", "Prod Closure"), ("del-sched-req-for-mc", "Delivery Schedule Req"),
    ("sample-lab-info", "Sample Lab Info"), ("stk-item-resp", "Stock Item Responsible"),
    ("stk-resp-person", "Stock Resp Person"), ("bal-di-ag-ic-inputs", "DI vs IC Inputs"),
    ("bal-ins-ag-offer-inputs", "INS vs Offer Inputs"), ("bal-inv-ag-di-inputs", "INV vs DI Inputs"),
    ("load-mrp-prod-bom", "MRP-Prod BOM Map"), ("load-bom-data", "BOM Data"),
    ("date-wise-rm-rate", "Date-wise RM Rate"), ("resp-person-master", "Responsible Persons"),
    ("input_api", "Input API (line commitments)"), ("feed", "Feed: Allocations"),
    ("input_api_users", "Input API: Users"), ("input_api_bal_insp", "Input API: Bal Insp Inputs"),
    ("bal-mc-docs", "Balance MC Documents"), ("sample-docs", "Sample Documents"),
    ("feed_mc_status_inputs", "Feed: MC Status Inputs"),
    ("request-for-offer", "Requests: For Offer"), ("request-prod-order", "Requests: Prod Order"),
    ("request-po-approval", "Requests: PO Approval"), ("req-mc-erp-date", "Requests: MC ERP Date"),
    ("transporter_master", "Transporter Master"),
];

const KEYS: [&str; 5] = ["rows", "items", "data", "records", "users"];

// shortcut: middle-column labels inferred from the page JS, not authoritative (same as gen_tables.py).
const PPT: [(&str, &[&str], &str); 6] = [
    ("sale", &["month", "item", "sale_value", "qty_mt"], "PPT Sale (month/item)"),
    ("prod", &["month", "item", "qty_mt", "prod_cost", "prod_value", "basis"], "PPT Production"),
    ("cons", &["month", "fg_item", "rm_item", "qty", "value", "n"], "PPT RM Consumption"),
    ("wip", &["month", "mc_item", "qty"], "PPT WIP"),
    ("wipc", &["month", "mc_item", "rm_item", "qty"], "PPT WIP Consumption"),
    ("anoms", &["month", "fg_item", "rm_item"], "PPT Anomalies"),
];

/// Key path to the main list-of-dicts in any of our JSON shapes (gen_tables' best_rows).
fn best_rows(s: &Sum) -> Option<Vec<&'static str>> {
    if let Sum::List { .. } = s {
        return s.rows_list().then(Vec::new);
    }
    for k in KEYS {
        let Some(v) = s.field(k) else { continue };
        if v.rows_list() {
            return Some(vec![k]);
        }
        if let Sum::Obj { .. } = v {
            for k2 in KEYS {
                if v.field(k2).is_some_and(Sum::rows_list) {
                    return Some(vec![k, k2]);
                }
            }
        }
    }
    None
}

/// What csv.writer.writerow(x) writes for a non-dict row: list items, dict keys or string chars.
fn iter_cells(r: &RawValue) -> Result<Vec<String>, String> {
    match to_j(r) {
        J::Arr(v) => Ok(v.iter().map(csv_cell).collect()),
        J::Obj(v) => Ok(v.into_iter().map(|(k, _)| k).collect()),
        J::Str(s) => Ok(s.chars().map(String::from).collect()),
        _ => Err("_csv.Error: iterable expected".into()),
    }
}

fn create(path: &Path) -> Result<BufWriter<File>, String> {
    File::create(path).map(BufWriter::new).map_err(es)
}

pub fn gen_tables(root: &Path, log: &mut Log) -> Result<Vec<Entry>, String> {
    let d = root.join("data");
    let mut files: Vec<String> = fs::read_dir(&d)
        .map_err(es)?
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|f| f.ends_with(".json"))
        .collect();
    files.sort();
    let mut man = Vec::new();
    for fname in &files {
        let stem = &fname[..fname.len() - 5];
        let src = d.join(fname);
        let Some(s) = summarize(&src) else { continue }; // unreadable / invalid JSON: skip
        let csv_name = format!("{stem}.csv");
        let is_obj = matches!(s, Sum::Obj { .. });

        // columns+rows shape (Oracle queries and /feed): rows are dicts keyed by column, or lists.
        if let (true, Some(Sum::List { items: cols, .. })) = (
            is_obj && (stem.starts_with("oracle_") || stem.starts_with("feed")),
            s.field("columns"),
        ) {
            let header: Vec<String> = cols.iter().map(csv_cell).collect();
            let nrows = match s.field("rows") {
                None => 0,
                Some(Sum::List { len, .. }) => *len,
                Some(_) => return Err(format!("TypeError: {fname} rows is not a list")),
            };
            let mut w = create(&d.join(&csv_name))?;
            csv_row(&mut w, &header).map_err(es)?;
            each_in(&src, &["rows"], |r| {
                let fields = match obj(&r) {
                    Some(ro) => cols
                        .iter()
                        .map(|c| match c {
                            J::Str(k) => ro.get(k).map(|v| csv_cell(&to_j(v))).unwrap_or_default(),
                            _ => String::new(),
                        })
                        .collect(),
                    None => iter_cells(&r)?,
                };
                csv_row(&mut w, &fields).map_err(es)
            })?;
            w.flush().map_err(es)?;
            let field = |k: &str| s.field(k).map(Sum::scalar).unwrap_or(J::Null);
            let name = if stem.starts_with("oracle_") {
                let q = field("query_name");
                format!("Oracle: {}", py_str(&if truthy(&q) { q } else { J::Str(stem.replace("oracle_", "")) }))
            } else if stem == "feed" {
                "Feed: Allocations".to_string() // bare /feed returns the list_allocations rows
            } else {
                let t = field("tab");
                format!("Feed: {}", py_str(&if truthy(&t) { t } else { J::Str(title(&stem.replace("feed_", "").replace('_', " "))) }))
            };
            man.push(Entry { file: csv_name, name, rows: nrows, cols: cols.len(), header });
            continue;
        }

        // /ppt/data: many analytics sections of HEADERLESS row-lists, one CSV each.
        if stem == "ppt_data" {
            if !is_obj {
                return Err("AttributeError: ppt_data.json is not an object".into());
            }
            for (sec, labels, ttl) in PPT {
                let nrows = match s.field(sec) {
                    Some(v) if !v.truthy() => continue,
                    None => continue,
                    Some(Sum::List { len, .. }) => *len,
                    Some(_) => return Err(format!("TypeError: ppt_data.{sec} is not a list")),
                };
                let mut width = 0;
                each_in(&src, &[sec], |r| {
                    width = width.max(iter_cells(&r)?.len());
                    Ok(())
                })?;
                let mut hdr: Vec<String> = labels.iter().map(|s| s.to_string()).collect();
                hdr.extend((labels.len()..width).map(|i| format!("c{i}")));
                let cn = format!("ppt_{sec}.csv");
                let mut w = create(&d.join(&cn))?;
                csv_row(&mut w, &hdr).map_err(es)?;
                each_in(&src, &[sec], |r| csv_row(&mut w, &iter_cells(&r)?).map_err(es))?;
                w.flush().map_err(es)?;
                man.push(Entry { file: cn, name: ttl.into(), rows: nrows, cols: width, header: hdr });
            }
            if let Some(items) = s.field("items").filter(|v| v.truthy()) {
                let Sum::Obj { len, .. } = items else { return Err("AttributeError: ppt_data.items is not a dict".into()) };
                let hdr: Vec<String> = ["item_code", "name", "type", "category", "subcategory", "uom", "stock_uom"]
                    .iter().map(|s| s.to_string()).collect();
                let mut w = create(&d.join("ppt_items.csv"))?;
                csv_row(&mut w, &hdr).map_err(es)?;
                each_entry_in(&src, &["items"], |code, v| {
                    let mut row = vec![code];
                    row.extend(iter_cells(&v)?.into_iter().take(6));
                    csv_row(&mut w, &row).map_err(es)
                })?;
                w.flush().map_err(es)?;
                man.push(Entry { file: "ppt_items.csv".into(), name: "PPT Item Master".into(), rows: *len, cols: 7, header: hdr });
            }
            if let Some(metal) = s.field("metal").filter(|v| v.truthy()) {
                let Sum::Obj { len, .. } = metal else { return Err("AttributeError: ppt_data.metal is not a dict".into()) };
                let hdr = vec!["item_code".to_string(), "metal".to_string()];
                let mut w = create(&d.join("ppt_metal.csv"))?;
                csv_row(&mut w, &hdr).map_err(es)?;
                each_entry_in(&src, &["metal"], |code, m| csv_row(&mut w, &[code, csv_cell(&to_j(&m))]).map_err(es))?;
                w.flush().map_err(es)?;
                man.push(Entry { file: "ppt_metal.csv".into(), name: "PPT Metal Map".into(), rows: *len, cols: 2, header: hdr });
            }
            continue;
        }

        let Some(path) = best_rows(&s) else { continue }; // config/scalar endpoints: skip
        // Pass 1: column union. First row's keys, then extras in first-seen order.
        // (Python used set order for the extras, which changed run to run.)
        let (mut cols, mut seen, mut nrows) = (Vec::<String>::new(), HashSet::<String>::new(), 0usize);
        each_in(&src, &path, |r| {
            let ro = obj(&r).ok_or(format!("AttributeError: {fname} has a row that is not a dict"))?;
            for k in ro.into_keys() {
                if seen.insert(k.clone()) {
                    cols.push(k);
                }
            }
            nrows += 1;
            Ok(())
        })?;
        drop(seen);
        // Pass 2: write rows.
        let mut w = create(&d.join(&csv_name))?;
        csv_row(&mut w, &cols).map_err(es)?;
        each_in(&src, &path, |r| {
            let ro = obj(&r).unwrap_or_default();
            let fields: Vec<String> = cols.iter().map(|c| ro.get(c).map(|v| csv_cell(&to_j(v))).unwrap_or_default()).collect();
            csv_row(&mut w, &fields).map_err(es)
        })?;
        w.flush().map_err(es)?;
        let name = NAMES
            .iter()
            .find(|(k, _)| *k == stem)
            .map(|(_, v)| v.to_string())
            .unwrap_or_else(|| title(&stem.replace('_', " ").replace('-', " ")));
        man.push(Entry { file: csv_name, name, rows: nrows, cols: cols.len(), header: cols });
    }

    man.sort_by(|a, b| b.rows.cmp(&a.rows)); // stable, like Python's sort
    let manifest = J::Obj(vec![
        ("tables".into(), J::Arr(man.iter().map(|m| J::Obj(vec![
            ("file".into(), J::Str(format!("data/{}", m.file))),
            ("name".into(), J::Str(m.name.clone())),
            ("rows".into(), J::Int(m.rows.to_string())),
            ("cols".into(), J::Int(m.cols.to_string())),
        ])).collect())),
        ("generated".into(), J::Str(chrono::Local::now().format("%Y-%m-%d %H:%M").to_string())),
    ]);
    fs::write(root.join("tables_manifest.json"), dumps(&manifest, Some(1), true, PY)).map_err(es)?;
    log.line(format!("{} tables in manifest:", man.len()));
    for m in &man {
        log.line(format!("  {:<28} {:>6} rows  {} cols", m.name, m.rows, m.cols));
    }
    Ok(man)
}
