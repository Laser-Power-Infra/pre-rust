//! Streaming JSON over files: a file is never held in memory, only one row at a time.
//!
//! `summarize` validates a file and returns its shape (scalars, list lengths, nested keys);
//! `each_in` walks to a list (or dict) by key path and hands over one element at a time.
//! shortcut: with duplicate keys the first occurrence is walked (Python keeps the last).

use crate::pyfmt::{es, is_obj, to_j, J};
use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;
use std::fmt;
use std::fs::File;
use std::io::BufReader;
use std::path::Path;

pub type Row = Box<RawValue>;

fn reader(path: &Path) -> Result<serde_json::Deserializer<serde_json::de::IoRead<BufReader<File>>>, String> {
    let f = File::open(path).map_err(es)?;
    Ok(serde_json::Deserializer::from_reader(BufReader::with_capacity(64 * 1024, f)))
}

/// Shape of a value. Objects keep their fields two levels deep; lists keep only
/// length + whether the first item is an object (items too for the root "columns").
#[derive(Debug)]
pub enum Sum {
    Scalar(J),
    List { len: usize, first_obj: bool, items: Vec<J> },
    Obj { len: usize, fields: Vec<(String, Sum)> },
}

impl Sum {
    pub fn field(&self, k: &str) -> Option<&Sum> {
        match self {
            Sum::Obj { fields, .. } => fields.iter().find(|(key, _)| key == k).map(|(_, v)| v),
            _ => None,
        }
    }
    pub fn truthy(&self) -> bool {
        match self {
            Sum::Scalar(j) => crate::pyfmt::truthy(j),
            Sum::List { len, .. } | Sum::Obj { len, .. } => *len > 0,
        }
    }
    /// A non-empty list whose first item is an object (gen_tables' row list).
    pub fn rows_list(&self) -> bool {
        matches!(self, Sum::List { first_obj: true, .. })
    }
    pub fn scalar(&self) -> J {
        match self {
            Sum::Scalar(j) => j.clone(),
            _ => J::Null,
        }
    }
}

struct SumSeed {
    depth: usize,
    keep: bool,
}

impl<'de> DeserializeSeed<'de> for SumSeed {
    type Value = Sum;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Sum, D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for SumSeed {
    type Value = Sum;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("any JSON value")
    }
    fn visit_unit<E>(self) -> Result<Sum, E> {
        Ok(Sum::Scalar(J::Null))
    }
    fn visit_bool<E>(self, v: bool) -> Result<Sum, E> {
        Ok(Sum::Scalar(J::Bool(v)))
    }
    fn visit_i64<E>(self, v: i64) -> Result<Sum, E> {
        Ok(Sum::Scalar(J::Int(v.to_string())))
    }
    fn visit_u64<E>(self, v: u64) -> Result<Sum, E> {
        Ok(Sum::Scalar(J::Int(v.to_string())))
    }
    fn visit_f64<E>(self, v: f64) -> Result<Sum, E> {
        Ok(Sum::Scalar(J::Float(v)))
    }
    fn visit_str<E>(self, v: &str) -> Result<Sum, E> {
        Ok(Sum::Scalar(J::Str(v.to_string())))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Sum, A::Error> {
        let (mut len, mut first_obj, mut items) = (0, false, Vec::new());
        if let Some(e) = seq.next_element::<Row>()? {
            first_obj = is_obj(&e);
            len = 1;
            if self.keep {
                items.push(to_j(&e));
            }
        }
        if self.keep {
            while let Some(e) = seq.next_element::<Row>()? {
                items.push(to_j(&e));
                len += 1;
            }
        } else {
            while seq.next_element::<IgnoredAny>()?.is_some() {
                len += 1;
            }
        }
        Ok(Sum::List { len, first_obj, items })
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Sum, A::Error> {
        let (mut len, mut fields) = (0, Vec::<(String, Sum)>::new());
        while let Some(k) = map.next_key::<String>()? {
            if self.depth < 2 {
                let v = map.next_value_seed(SumSeed { depth: self.depth + 1, keep: self.depth == 0 && k == "columns" })?;
                match fields.iter_mut().find(|(key, _)| *key == k) {
                    Some(slot) => slot.1 = v, // duplicate key: last wins, like Python
                    None => {
                        len += 1;
                        fields.push((k, v));
                    }
                }
            } else {
                map.next_value::<IgnoredAny>()?;
                len += 1;
            }
        }
        Ok(Sum::Obj { len, fields })
    }
}

/// Validate the whole file and return its shape; None if missing or not valid JSON.
pub fn summarize(path: &Path) -> Option<Sum> {
    let mut de = reader(path).ok()?;
    let s = SumSeed { depth: 0, keep: false }.deserialize(&mut de).ok()?;
    de.end().ok()?;
    Some(s)
}

struct Walk<'k, 'f, F> {
    keys: &'k [&'k str],
    f: &'f mut F,
    map_mode: bool,
}

impl<'de, F: FnMut(Option<String>, Row) -> Result<(), String>> DeserializeSeed<'de> for Walk<'_, '_, F> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de, F: FnMut(Option<String>, Row) -> Result<(), String>> Visitor<'de> for Walk<'_, '_, F> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("any JSON value")
    }
    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }
    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }
    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        Ok(())
    }
    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        Ok(())
    }
    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        Ok(())
    }
    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        Ok(())
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        if self.keys.is_empty() && !self.map_mode {
            while let Some(e) = seq.next_element::<Row>()? {
                (self.f)(None, e).map_err(de::Error::custom)?;
            }
        } else {
            while seq.next_element::<IgnoredAny>()?.is_some() {}
        }
        Ok(())
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        if self.keys.is_empty() {
            if self.map_mode {
                while let Some(k) = map.next_key::<String>()? {
                    let v: Row = map.next_value()?;
                    (self.f)(Some(k), v).map_err(de::Error::custom)?;
                }
            } else {
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
            }
            return Ok(());
        }
        let mut done = false;
        while let Some(k) = map.next_key::<String>()? {
            if !done && k == self.keys[0] {
                done = true;
                map.next_value_seed(Walk { keys: &self.keys[1..], f: &mut *self.f, map_mode: self.map_mode })?;
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(())
    }
}

fn walk(path: &Path, keys: &[&str], map_mode: bool, f: &mut impl FnMut(Option<String>, Row) -> Result<(), String>) -> Result<(), String> {
    let mut de = reader(path)?;
    Walk { keys, f, map_mode }.deserialize(&mut de).map_err(es)
}

/// Call `f` for each item of the list at `keys` (nothing if missing or not a list).
pub fn each_in(path: &Path, keys: &[&str], mut f: impl FnMut(Row) -> Result<(), String>) -> Result<(), String> {
    walk(path, keys, false, &mut |_, r| f(r))
}

/// Call `f` for each (key, value) of the dict at `keys`.
pub fn each_entry_in(path: &Path, keys: &[&str], mut f: impl FnMut(String, Row) -> Result<(), String>) -> Result<(), String> {
    walk(path, keys, true, &mut |k, r| f(k.unwrap_or_default(), r))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn walks_and_summarizes() {
        let p = std::env::temp_dir().join("pre_rust_jstream_test.json");
        std::fs::write(&p, r#"{"x": 1, "data": {"data": [{"a": 1}, {"b": [2]}], "n": "s"}, "columns": ["c1", 2], "m": {"k1": [1], "k2": null}}"#).unwrap();
        let s = summarize(&p).unwrap();
        assert!(s.field("data").unwrap().field("data").unwrap().rows_list());
        assert!(matches!(s.field("columns"), Some(Sum::List { len: 2, items, .. }) if items[0] == J::Str("c1".into())));
        let mut got = Vec::new();
        each_in(&p, &["data", "data"], |r| { got.push(r.get().to_string()); Ok(()) }).unwrap();
        assert_eq!(got, [r#"{"a": 1}"#, r#"{"b": [2]}"#]);
        let mut keys = Vec::new();
        each_entry_in(&p, &["m"], |k, _| { keys.push(k); Ok(()) }).unwrap();
        assert_eq!(keys, ["k1", "k2"]);
        std::fs::write(&p, "{bad").unwrap();
        assert!(summarize(&p).is_none());
        let _ = std::fs::remove_file(&p);
    }
}
