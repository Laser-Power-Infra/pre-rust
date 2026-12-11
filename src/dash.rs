//! analyze.py + build_dashboard.py: KPIs/top-N -> dashboard_data.json -> dashboard.html.

use crate::pyfmt::*;
use crate::sync::Log;
use serde_json::value::RawValue;
use std::collections::HashMap;
use std::fs;
use std::path::Path;

const TEMPLATE: &str = include_str!("dashboard_template.html");

fn load(root: &Path, name: &str) -> Option<String> {
    fs::read_to_string(root.join("data").join(name)).ok()
}

/// Walk nested keys; [] if the file is missing or the shape changed.
fn dig<'a>(text: &'a Option<String>, keys: &[&str]) -> Vec<&'a RawValue> {
    let Some(mut j) = text.as_deref().and_then(parse) else { return vec![] };
    for k in keys {
        match obj(j).and_then(|o| o.get(*k).copied()) {
            Some(v) => j = v,
            None => return vec![],
        }
    }
    arr(j).unwrap_or_default()
}

fn field(o: &Obj, k: &str) -> J {
    o.get(k).map(|v| to_j(v)).unwrap_or(J::Null)
}

fn or_dash(j: J) -> J {
    if truthy(&j) { j } else { J::Str("—".into()) }
}

fn strip(j: J) -> J {
    J::Str(py_str(&j).trim().to_string())
}

/// Insertion-ordered tally (Counter / defaultdict(float)).
#[derive(Default)]
struct Tally {
    keys: Vec<J>,
    vals: Vec<f64>,
    idx: HashMap<String, usize>,
}

impl Tally {
    fn add(&mut self, k: J, v: f64) {
        let key = match &k {
            J::Str(s) => format!("s{s}"),
            other => format!("r{}", repr(other)),
        };
        match self.idx.get(&key) {
            Some(&i) => self.vals[i] += v,
            None => {
                self.idx.insert(key, self.keys.len());
                self.keys.push(k);
                self.vals.push(v);
            }
        }
    }
}

fn lv(label: J, value: J) -> J {
    J::Obj(vec![("label".into(), label), ("value".into(), value)])
}

/// sorted(items, key=-value)[:n] — stable, like Python.
fn top(mut items: Vec<(J, J, f64)>, n: usize) -> J {
    items.sort_by(|a, b| b.2.partial_cmp(&a.2).unwrap_or(std::cmp::Ordering::Equal));
    J::Arr(items.into_iter().take(n).map(|(l, v, _)| lv(l, v)).collect())
}

/// Counter.most_common(n)
fn topn(t: Tally, n: usize) -> J {
    top(t.keys.into_iter().zip(t.vals).map(|(k, c)| (k, J::Int((c as u64).to_string()), c)).collect(), n)
}

/// Sums by key, rounded to int, sorted desc.
fn top_sums(t: Tally, n: usize) -> J {
    top(
        t.keys.into_iter().zip(t.vals).map(|(k, v)| {
            let r = round0(v);
            let s = if let J::Int(x) = &r { x.parse().unwrap_or(0.0) } else { 0.0 };
            (k, r, s)
        }).collect(),
        n,
    )
}

fn rows_of<'a>(text: &'a Option<String>) -> Vec<&'a RawValue> {
    dig(text, &["rows"])
}

pub fn analyze(root: &Path, log: &mut Log) -> Result<J, String> {
    let mut kpis: Vec<(String, J)> = Vec::new();
    let mut charts: Vec<(String, J)> = Vec::new();
    let int = |n: usize| J::Int(n.to_string());

    // --- Receivables (workongrid): outstanding_amount per party ---
    {
        let t = load(root, "workongrid-data.json");
        let wog = dig(&t, &["data", "data"]);
        let (mut by_party, mut total_out, mut open_inv) = (Tally::default(), 0.0, 0);
        for r in &wog {
            let o = obj(r).unwrap_or_default();
            let amt = fnum(&field(&o, "outstanding_amount"));
            if amt != 0.0 {
                total_out += amt;
                open_inv += 1;
                by_party.add(strip(or_dash(field(&o, "party_name"))), amt);
            }
        }
        kpis.push(("outstanding_total".into(), round0(total_out)));
        kpis.push(("open_invoices".into(), int(open_inv)));
        kpis.push(("invoices_total".into(), int(wog.len())));
        charts.push(("outstanding_by_party".into(), top_sums(by_party, 10)));
    }
    // --- Hedging requests: value (rate) by responsible person ---
    {
        let t = load(root, "hedging-requests.json");
        let hreq = dig(&t, &["data"]);
        let (mut by_emp, mut rates) = (Tally::default(), Vec::new());
        for r in &hreq {
            let o = obj(r).unwrap_or_default();
            let rate = fnum(&field(&o, "rate"));
            rates.push(rate);
            by_emp.add(strip(or_dash(field(&o, "emp_name"))), rate);
        }
        kpis.push(("hedging_requests".into(), int(hreq.len())));
        kpis.push(("hedging_value".into(), round0(py_sum(rates))));
        charts.push(("hedging_by_person".into(), top_sums(by_emp, 10)));
    }
    // --- Dead stock: by stock_type & top godowns ---
    {
        let t = load(root, "dead-stock-api.json");
        let dead = dig(&t, &["items"]);
        let (mut by_type, mut by_godown) = (Tally::default(), Tally::default());
        for d in &dead {
            let o = obj(d).unwrap_or_default();
            by_type.add(or_dash(field(&o, "stock_type")), 1.0);
            by_godown.add(or_dash(field(&o, "godown_code")), 1.0);
        }
        kpis.push(("dead_stock_lines".into(), int(dead.len())));
        charts.push(("dead_by_type".into(), topn(by_type, 6)));
        charts.push(("dead_by_godown".into(), topn(by_godown, 10)));
    }
    // --- Stuck machines: by reason ---
    {
        let t = load(root, "mc-stuck-list.json");
        let stuck = rows_of(&t);
        let mut by_reason = Tally::default();
        for s in &stuck {
            let o = obj(s).unwrap_or_default();
            let reason = py_str(&strip(or_dash(field(&o, "stuck_reason"))));
            by_reason.add(J::Str(take_chars(&reason, 40)), 1.0);
        }
        kpis.push(("stuck_machines".into(), int(stuck.len())));
        charts.push(("stuck_by_reason".into(), topn(by_reason, 8)));
    }
    // --- RM master: items per responsible person ---
    {
        let t = load(root, "rm-rank-master.json");
        let rm = rows_of(&t);
        let mut by_person = Tally::default();
        for r in &rm {
            let o = obj(r).unwrap_or_default();
            by_person.add(strip(or_dash(field(&o, "responsible_person"))), 1.0);
        }
        kpis.push(("rm_items".into(), int(rm.len())));
        charts.push(("rm_by_person".into(), topn(by_person, 10)));
    }
    // --- Production done this month: total + top MCs ---
    {
        let t = load(root, "prod-done-month.json");
        let prod = rows_of(&t);
        let mut dones = Vec::new();
        let mut items = Vec::new();
        for p in &prod {
            let o = obj(p).unwrap_or_default();
            let done = fnum(&field(&o, "done"));
            dones.push(done);
            let v = round2(done);
            items.push((field(&o, "mc_no"), J::Float(v), v));
        }
        // sum([]) is the int 0 in Python, so an empty month dumps as 0, not 0.0
        kpis.push(("prod_done_total".into(), if prod.is_empty() { int(0) } else { J::Float(round2(py_sum(dones))) }));
        kpis.push(("prod_mcs".into(), int(prod.len())));
        charts.push(("prod_top_mc".into(), top(items, 10)));
    }
    // --- Roster: by shift ---
    {
        let t = load(root, "khg_roster.json");
        let ros = rows_of(&t);
        let mut by_shift = Tally::default();
        for r in &ros {
            let o = obj(r).unwrap_or_default();
            by_shift.add(or_dash(field(&o, "shift_code")), 1.0);
        }
        kpis.push(("roster_rows".into(), int(ros.len())));
        charts.push(("roster_by_shift".into(), topn(by_shift, 8)));
    }
    // --- Capacity by category (top) ---
    {
        let t = load(root, "mss-category-capacity.json");
        let cap = rows_of(&t);
        let items = cap
            .iter()
            .map(|c| {
                let o = obj(c).unwrap_or_default();
                let v = fnum(&field(&o, "capacity_per_day"));
                (J::Str(take_chars(&py_str(&or_dash(field(&o, "category"))), 30)), J::Float(v), v)
            })
            .collect();
        charts.push(("capacity_by_cat".into(), top(items, 10)));
    }
    // --- RM rate records count (a missing file fails the step, as in Python) ---
    {
        let t = load(root, "date-wise-rm-rate.json")
            .ok_or("FileNotFoundError: data/date-wise-rm-rate.json")?;
        let o = parse(&t).and_then(obj).ok_or("date-wise-rm-rate.json is not a JSON object")?;
        kpis.push(("rm_rate_records".into(), o.get("count").map(|v| to_j(v)).unwrap_or(int(0))));
    }

    let out = J::Obj(vec![
        ("kpis".into(), J::Obj(kpis.clone())),
        ("charts".into(), J::Obj(charts)),
        ("generated".into(), J::Str(chrono::Local::now().format("%Y-%m-%d %H:%M").to_string())),
    ]);
    let text = dumps(&out, Some(1), true, PY);
    fs::write(root.join("dashboard_data.json"), &text).map_err(es)?;
    log.line("KPIs:");
    for (k, v) in &kpis {
        log.line(format!("  {k:<22} {}", commas_j(v)));
    }
    log.line(format!("\nWrote dashboard_data.json ({} B)", commas(text.len())));
    Ok(out)
}

/// build_dashboard.py: self-contained dashboard.html with the data inlined.
pub fn build_dashboard(root: &Path, data: &J, log: &mut Log) -> Result<(), String> {
    let k = |name: &str| commas_j(get(data, "kpis").and_then(|x| get(x, name)).unwrap_or(&J::Null));
    let generated = get(data, "generated").map(py_str).unwrap_or_default();
    let html = TEMPLATE
        .replace("__DATA__", &dumps(data, None, true, PY))
        .replace("__GEN__", &generated)
        .replace("__INV__", &k("invoices_total"))
        .replace("__RM__", &k("rm_items"))
        .replace("__RATE__", &k("rm_rate_records"))
        .replace("__STUCK__", &k("stuck_machines"))
        .replace("__DEAD__", &k("dead_stock_lines"))
        .replace("__ROSTER__", &k("roster_rows"))
        .replace("__RMITEMS__", &k("rm_items"));
    fs::write(root.join("dashboard.html"), &html).map_err(es)?;
    log.line(format!("wrote dashboard.html ({} B)", commas(html.chars().count())));
    Ok(())
}
