//! Python-compatible formatting, so every file and DB value matches what the Python
//! pipeline produced: str()/repr() of JSON values, json.dumps, csv.writer, str.title, float().
//!
//! JSON is read as borrowed `&RawValue` slices of the file text, so a big file costs about
//! its own size in memory, not a full parsed tree.

use indexmap::IndexMap;
use serde_json::value::RawValue;
use std::io::{self, Write};

/// A small owned JSON value, used only where Python built or re-dumped values.
#[derive(Clone, Debug, PartialEq)]
pub enum J {
    Null,
    Bool(bool),
    Int(String),
    Float(f64),
    Str(String),
    Arr(Vec<J>),
    Obj(Vec<(String, J)>),
}

pub type Obj<'a> = IndexMap<String, &'a RawValue>;

pub fn es(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn lead(r: &RawValue) -> u8 {
    r.get().bytes().find(|b| !b.is_ascii_whitespace()).unwrap_or(b'n')
}

pub fn parse(text: &str) -> Option<&RawValue> {
    serde_json::from_str(text).ok()
}

pub fn is_obj(r: &RawValue) -> bool {
    lead(r) == b'{'
}

pub fn obj(r: &RawValue) -> Option<Obj<'_>> {
    if is_obj(r) {
        serde_json::from_str(r.get()).ok()
    } else {
        None
    }
}

pub fn arr(r: &RawValue) -> Option<Vec<&RawValue>> {
    if lead(r) == b'[' {
        serde_json::from_str(r.get()).ok()
    } else {
        None
    }
}

pub fn num(t: &str) -> J {
    if t.contains(['.', 'e', 'E']) {
        J::Float(t.parse().unwrap_or(f64::NAN))
    } else if t == "-0" {
        J::Int("0".into())
    } else {
        J::Int(t.into())
    }
}

pub fn to_j(r: &RawValue) -> J {
    match lead(r) {
        b'n' => J::Null,
        b't' => J::Bool(true),
        b'f' => J::Bool(false),
        b'"' => J::Str(serde_json::from_str(r.get()).unwrap_or_default()),
        b'[' => J::Arr(arr(r).unwrap_or_default().into_iter().map(to_j).collect()),
        b'{' => J::Obj(obj(r).unwrap_or_default().into_iter().map(|(k, v)| (k, to_j(v))).collect()),
        _ => num(r.get().trim()),
    }
}

/// Python truthiness without materialising big lists/objects.
pub fn truthy_raw(r: &RawValue) -> bool {
    let t = r.get().trim();
    match lead(r) {
        b'[' | b'{' => t[1..].trim_start().len() > 1,
        b'"' => t.len() > 2,
        _ => truthy(&to_j(r)),
    }
}

pub fn truthy(j: &J) -> bool {
    match j {
        J::Null => false,
        J::Bool(b) => *b,
        J::Int(s) => s != "0",
        J::Float(f) => *f != 0.0,
        J::Str(s) => !s.is_empty(),
        J::Arr(v) => !v.is_empty(),
        J::Obj(v) => !v.is_empty(),
    }
}

/// Insert like a Python dict: an existing key keeps its position, takes the new value.
pub fn upsert(v: &mut Vec<(String, J)>, k: &str, val: J) {
    match v.iter_mut().find(|(key, _)| key == k) {
        Some(slot) => slot.1 = val,
        None => v.push((k.to_string(), val)),
    }
}

pub fn get<'a>(j: &'a J, k: &str) -> Option<&'a J> {
    match j {
        J::Obj(v) => v.iter().find(|(key, _)| key == k).map(|(_, x)| x),
        _ => None,
    }
}

/// Python `str(x)`.
pub fn py_str(j: &J) -> String {
    match j {
        J::Str(s) => s.clone(),
        _ => repr(j),
    }
}

/// What csv.writer writes for a value: None -> "", else str(x).
pub fn csv_cell(j: &J) -> String {
    match j {
        J::Null => String::new(),
        _ => py_str(j),
    }
}

/// Python `repr(x)` for JSON-shaped values.
pub fn repr(j: &J) -> String {
    match j {
        J::Null => "None".into(),
        J::Bool(true) => "True".into(),
        J::Bool(false) => "False".into(),
        J::Int(s) => s.clone(),
        J::Float(f) => float_repr(*f),
        J::Str(s) => repr_str(s),
        J::Arr(v) => format!("[{}]", v.iter().map(repr).collect::<Vec<_>>().join(", ")),
        J::Obj(v) => format!(
            "{{{}}}",
            v.iter().map(|(k, x)| format!("{}: {}", repr_str(k), repr(x))).collect::<Vec<_>>().join(", ")
        ),
    }
}

/// Python float repr: shortest round-trip digits, exponent form outside 1e-4 <= |x| < 1e16.
pub fn float_repr(x: f64) -> String {
    if x.is_nan() {
        return "nan".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf" } else { "-inf" }.into();
    }
    let s = format!("{:e}", x);
    let (mant, exp) = s.split_once('e').unwrap();
    let exp: i32 = exp.parse().unwrap();
    let (neg, mant) = match mant.strip_prefix('-') {
        Some(m) => (true, m),
        None => (false, mant),
    };
    let digits: String = mant.chars().filter(|c| *c != '.').collect();
    let decpt = exp + 1;
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    if decpt > -4 && decpt <= 16 {
        if decpt <= 0 {
            out.push_str("0.");
            out.push_str(&"0".repeat((-decpt) as usize));
            out.push_str(&digits);
        } else if decpt as usize >= digits.len() {
            out.push_str(&digits);
            out.push_str(&"0".repeat(decpt as usize - digits.len()));
            out.push_str(".0");
        } else {
            out.push_str(&digits[..decpt as usize]);
            out.push('.');
            out.push_str(&digits[decpt as usize..]);
        }
    } else {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        let e = decpt - 1;
        out.push_str(&format!("e{}{:02}", if e < 0 { '-' } else { '+' }, e.abs()));
    }
    out
}

// shortcut: covers controls, separators, format chars and private use; Python also treats
// unassigned code points as unprintable. Only matters for nested values written into a CSV cell.
fn printable(c: char) -> bool {
    if c.is_control() {
        return false;
    }
    !matches!(c as u32,
        0xa0 | 0xad | 0x1680 | 0x2000..=0x200f | 0x2028..=0x202f | 0x205f..=0x206f
        | 0x3000 | 0xfeff | 0xfff9..=0xfffb | 0xe000..=0xf8ff)
}

pub fn repr_str(s: &str) -> String {
    let q = if s.contains('\'') && !s.contains('"') { '"' } else { '\'' };
    let mut out = String::with_capacity(s.len() + 2);
    out.push(q);
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c if c == q => {
                out.push('\\');
                out.push(c);
            }
            c if printable(c) => out.push(c),
            c => {
                let u = c as u32;
                if u <= 0xff {
                    out.push_str(&format!("\\x{:02x}", u));
                } else if u <= 0xffff {
                    out.push_str(&format!("\\u{:04x}", u));
                } else {
                    out.push_str(&format!("\\U{:08x}", u));
                }
            }
        }
    }
    out.push(q);
    out
}

/// Python json.dumps separators.
pub const PY: (&str, &str) = (", ", ": ");
/// FastAPI's response separators.
pub const COMPACT: (&str, &str) = (",", ":");

/// Python `json.dumps(j, indent=indent, ensure_ascii=ascii)`; with indent the item separator is ",".
pub fn dumps(j: &J, indent: Option<usize>, ascii: bool, sep: (&str, &str)) -> String {
    let mut s = String::new();
    dump(j, &mut s, indent, 0, ascii, sep);
    s
}

fn nl(out: &mut String, indent: Option<usize>, lvl: usize) {
    if let Some(n) = indent {
        out.push('\n');
        out.push_str(&" ".repeat(n * lvl));
    }
}

fn dump(j: &J, out: &mut String, ind: Option<usize>, lvl: usize, ascii: bool, sep: (&str, &str)) {
    let item = if ind.is_some() { "," } else { sep.0 };
    match j {
        J::Null => out.push_str("null"),
        J::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        J::Int(s) => out.push_str(s),
        J::Float(f) if f.is_nan() => out.push_str("NaN"),
        J::Float(f) if f.is_infinite() => out.push_str(if *f > 0.0 { "Infinity" } else { "-Infinity" }),
        J::Float(f) => out.push_str(&float_repr(*f)),
        J::Str(s) => json_str(out, s, ascii),
        J::Arr(v) if v.is_empty() => out.push_str("[]"),
        J::Obj(v) if v.is_empty() => out.push_str("{}"),
        J::Arr(v) => {
            out.push('[');
            for (i, x) in v.iter().enumerate() {
                if i > 0 {
                    out.push_str(item);
                }
                nl(out, ind, lvl + 1);
                dump(x, out, ind, lvl + 1, ascii, sep);
            }
            nl(out, ind, lvl);
            out.push(']');
        }
        J::Obj(v) => {
            out.push('{');
            for (i, (k, x)) in v.iter().enumerate() {
                if i > 0 {
                    out.push_str(item);
                }
                nl(out, ind, lvl + 1);
                json_str(out, k, ascii);
                out.push_str(sep.1);
                dump(x, out, ind, lvl + 1, ascii, sep);
            }
            nl(out, ind, lvl);
            out.push('}');
        }
    }
}

pub fn json_str(out: &mut String, s: &str, ascii: bool) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (ascii && (c as u32) > 0x7e) => {
                let mut buf = [0u16; 2];
                for u in c.encode_utf16(&mut buf) {
                    out.push_str(&format!("\\u{:04x}", u));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Remove whitespace outside strings (Postgres json text -> FastAPI's compact form).
pub fn compact(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let (mut in_str, mut esc) = (false, false);
    for c in s.chars() {
        if in_str {
            out.push(c);
            if esc {
                esc = false;
            } else if c == '\\' {
                esc = true;
            } else if c == '"' {
                in_str = false;
            }
        } else if c == '"' {
            in_str = true;
            out.push(c);
        } else if !matches!(c, ' ' | '\t' | '\n' | '\r') {
            out.push(c);
        }
    }
    out
}

/// One csv.writer row (QUOTE_MINIMAL, "\r\n").
pub fn csv_row<W: Write, S: AsRef<str>>(w: &mut W, fields: &[S]) -> io::Result<()> {
    let only = fields.len() == 1;
    for (i, f) in fields.iter().enumerate() {
        if i > 0 {
            w.write_all(b",")?;
        }
        let f = f.as_ref();
        if f.contains([',', '"', '\r', '\n']) || (only && f.is_empty()) {
            w.write_all(b"\"")?;
            w.write_all(f.replace('"', "\"\"").as_bytes())?;
            w.write_all(b"\"")?;
        } else {
            w.write_all(f.as_bytes())?;
        }
    }
    w.write_all(b"\r\n")
}

/// Python str.title().
pub fn title(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut prev_cased = false;
    for c in s.chars() {
        let cased = c.is_lowercase() || c.is_uppercase();
        if prev_cased {
            out.extend(c.to_lowercase());
        } else {
            out.extend(c.to_uppercase());
        }
        prev_cased = cased;
    }
    out
}

/// Python float(s): surrounding whitespace and digit-separating underscores allowed.
pub fn py_float(s: &str) -> Option<f64> {
    let t = s.trim();
    if t.contains('_') {
        let b = t.as_bytes();
        for i in 0..b.len() {
            if b[i] == b'_' && !(i > 0 && i + 1 < b.len() && b[i - 1].is_ascii_digit() && b[i + 1].is_ascii_digit()) {
                return None;
            }
        }
        return t.replace('_', "").parse().ok();
    }
    t.parse().ok()
}

/// analyze.py fnum: float(str(x).replace(",", "")), 0.0 on failure.
pub fn fnum(j: &J) -> f64 {
    py_float(&py_str(j).replace(',', "")).unwrap_or(0.0)
}

/// Python 3.12+ sum() of floats (Neumaier compensated); plain `+=` loops stay plain.
pub fn py_sum(xs: impl IntoIterator<Item = f64>) -> f64 {
    let (mut s, mut c) = (0.0f64, 0.0f64);
    for x in xs {
        let t = s + x;
        c += if s.abs() >= x.abs() { (s - t) + x } else { (x - t) + s };
        s = t;
    }
    if c != 0.0 && c.is_finite() { s + c } else { s }
}

/// Python round(x, 2).
pub fn round2(x: f64) -> f64 {
    if !x.is_finite() {
        return x;
    }
    format!("{:.2}", x).parse().unwrap()
}

/// Python round(x) -> int (half to even).
pub fn round0(x: f64) -> J {
    let s = format!("{:.0}", x.round_ties_even());
    J::Int(if s == "-0" { "0".into() } else { s })
}

/// Python f"{n:,}" for an integer string.
pub fn commas(n: impl ToString) -> String {
    let s = n.to_string();
    let (sign, digits) = match s.strip_prefix('-') {
        Some(d) => ("-", d),
        None => ("", s.as_str()),
    };
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    format!("{sign}{out}")
}

/// Python f"{x:,}" for a JSON number (strings pass through as str(x)).
pub fn commas_j(j: &J) -> String {
    match j {
        J::Int(s) => commas(s),
        J::Float(f) if f.is_finite() => {
            let r = float_repr(*f);
            if r.contains('e') {
                return r;
            }
            let (int, frac) = r.split_once('.').unwrap_or((&r, ""));
            if frac.is_empty() { commas(int) } else { format!("{}.{}", commas(int), frac) }
        }
        J::Bool(b) => (*b as u8).to_string(),
        _ => py_str(j),
    }
}

/// Python s[:n] on code points.
pub fn take_chars(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floats_match_python_repr() {
        for (x, want) in [
            (1.0, "1.0"), (0.1, "0.1"), (1e16, "1e+16"), (1234567890123456.0, "1234567890123456.0"),
            (1e-5, "1e-05"), (0.0001, "0.0001"), (-0.0, "-0.0"), (1.5e-7, "1.5e-07"), (123.456, "123.456"),
            (2.5e20, "2.5e+20"), (0.0, "0.0"),
        ] {
            assert_eq!(float_repr(x), want, "{x}");
        }
    }

    #[test]
    fn python_str_title_csv() {
        assert_eq!(title("stock recon counts"), "Stock Recon Counts");
        assert_eq!(title("abc1def x2y"), "Abc1Def X2Y");
        assert_eq!(repr(&J::Obj(vec![("a".into(), J::Arr(vec![J::Null, J::Bool(true), J::Float(2.0)]))])), "{'a': [None, True, 2.0]}");
        assert_eq!(repr_str("it's"), "\"it's\"");
        let mut v = Vec::new();
        csv_row(&mut v, &["a,b", "q\"x", "", "n\nl"]).unwrap();
        csv_row(&mut v, &[""]).unwrap();
        assert_eq!(String::from_utf8(v).unwrap(), "\"a,b\",\"q\"\"x\",,\"n\nl\"\r\n\"\"\r\n");
        assert_eq!(fnum(&J::Str(" 1,234.5 ".into())), 1234.5);
        assert_eq!(fnum(&J::Null), 0.0);
        assert_eq!(round2(2.675), 2.67);
        assert_eq!(round0(2.5), J::Int("2".into()));
        assert_eq!(commas(1234567), "1,234,567");
        assert_eq!(compact("{\"a\" : [1, 2], \"b c\": \"x y\"}"), "{\"a\":[1,2],\"b c\":\"x y\"}");
    }
}
