//! The policy of the vectors of a catalog: the durable namespace
//! `zoe.vectors` (ADR 0071, section 2).
//!
//! The key is the 8 bytes of the oid of the `Catalog` object. The value is
//! a JSON object:
//!
//! ```json
//! {"models": ["model-a"], "indexes": ["SearchableText"], "size": 1000, "overlap": 200,
//!  "encoding": "f16", "types": {"File": {"size": 2000}, "Image": null}}
//! ```
//!
//! A key that the table of ADR 0071 does not list, a value out of its
//! range, and a value that is not JSON make the policy invalid.
//!
//! The fingerprint of a policy is the xxh3-64 hash, seed 0, of the compact
//! JSON text, with sorted keys, of the version of the cut (`cut`) and of
//! `encoding`, `indexes` (sorted), `overlap`, `size` and `types` of the
//! policy, with the defaults filled in. The models are not in it.

use std::collections::BTreeMap;

use serde_json::{Map, Value as Json};
use xxhash_rust::xxh3::xxh3_64;

/// The durable namespace of the policies.
pub const NAMESPACE: &str = "zoe.vectors";

/// The version of the cut of the passages (ADR 0071, section 1).
pub const CUT_VERSION: u64 = 1;

/// The most models of a policy.
pub const MAX_MODELS: usize = 4;

/// The most bytes of a model id.
pub const MODEL_BYTES: usize = 200;

/// The default size of a passage, in characters.
pub const SIZE: u64 = 1_000;

/// The default overlap of two passages, in characters.
pub const OVERLAP: u64 = 200;

/// The cut of the passages of a type: its size and its overlap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cut {
    /// The most characters of a passage.
    pub size: u64,
    /// The characters that two passages share.
    pub overlap: u64,
}

/// The policy of one catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Policy {
    /// The ids of the models. The first one answers the queries.
    pub models: Vec<String>,
    /// The ids of the text indexes that give passages.
    pub indexes: Vec<String>,
    /// The cut of a rid with no type of its own.
    pub cut: Cut,
    /// The encoding: `f32`, `f16` or `i8`.
    pub encoding: String,
    /// The cut of each `portal_type` that has its own, `None` for no
    /// passage.
    pub types: BTreeMap<String, Option<Cut>>,
    /// The fingerprint.
    pub fingerprint: u64,
}

impl Policy {
    /// The policy of the JSON text `bytes`, or why it is invalid.
    pub fn parse(bytes: &[u8]) -> Result<Policy, String> {
        let value: Json = serde_json::from_slice(bytes).map_err(|e| format!("not JSON: {e}"))?;
        let Json::Object(object) = value else {
            return Err("not a JSON object".to_owned());
        };
        let mut models = None;
        let mut indexes = vec!["SearchableText".to_owned()];
        let mut cut = Cut {
            size: SIZE,
            overlap: OVERLAP,
        };
        let mut encoding = "f16".to_owned();
        let mut types = BTreeMap::new();
        let mut type_values = None;
        for (key, value) in &object {
            match key.as_str() {
                "models" => models = Some(strings(value, "models", MODEL_BYTES)?),
                "indexes" => indexes = strings(value, "indexes", 255)?,
                "size" => cut.size = size(value, "size")?,
                "overlap" => cut.overlap = count(value, "overlap")?,
                "encoding" => {
                    encoding = match value.as_str() {
                        Some(e @ ("f32" | "f16" | "i8")) => e.to_owned(),
                        _ => return Err("encoding: not f32, f16 or i8".to_owned()),
                    }
                }
                "types" => {
                    let Json::Object(map) = value else {
                        return Err("types: not an object".to_owned());
                    };
                    type_values = Some(map.clone());
                }
                other => return Err(format!("the key {other} is not a key of a policy")),
            }
        }
        if let Some(map) = type_values {
            for (name, value) in map {
                let own = match value {
                    Json::Null => None,
                    Json::Object(fields) => {
                        let mut own = cut;
                        for (field, value) in &fields {
                            match field.as_str() {
                                "size" => own.size = size(value, "size of a type")?,
                                "overlap" => own.overlap = count(value, "overlap of a type")?,
                                other => {
                                    return Err(format!("the key {other} is not a key of a type"));
                                }
                            }
                        }
                        Some(own)
                    }
                    _ => return Err(format!("types: {name} is not null or an object")),
                };
                types.insert(name, own);
            }
        }
        let Some(models) = models else {
            return Err("no models".to_owned());
        };
        if models.is_empty() || models.len() > MAX_MODELS {
            return Err(format!("models: 1 to {MAX_MODELS} ids"));
        }
        let mut policy = Policy {
            models,
            indexes,
            cut,
            encoding,
            types,
            fingerprint: 0,
        };
        policy.fingerprint = xxh3_64(policy.fingerprint_text().as_bytes());
        Ok(policy)
    }

    /// The text whose hash is the fingerprint.
    pub fn fingerprint_text(&self) -> String {
        let mut indexes = self.indexes.clone();
        indexes.sort();
        let cut = |c: &Cut| {
            let mut m = Map::new();
            m.insert("overlap".into(), Json::from(c.overlap));
            m.insert("size".into(), Json::from(c.size));
            Json::Object(m)
        };
        let mut types = Map::new();
        for (name, own) in &self.types {
            types.insert(name.clone(), own.as_ref().map_or(Json::Null, cut));
        }
        // The keys go in sorted order, so the text is the same whatever
        // the map of serde_json keeps.
        let mut m = Map::new();
        m.insert("cut".into(), Json::from(CUT_VERSION));
        m.insert("encoding".into(), Json::from(self.encoding.clone()));
        m.insert("indexes".into(), Json::from(indexes));
        m.insert("overlap".into(), Json::from(self.cut.overlap));
        m.insert("size".into(), Json::from(self.cut.size));
        m.insert("types".into(), Json::Object(types));
        Json::Object(m).to_string()
    }

    /// The models, each once, in the order of the policy.
    pub fn distinct_models(&self) -> Vec<&str> {
        let mut out: Vec<&str> = Vec::new();
        for model in &self.models {
            if !out.contains(&model.as_str()) {
                out.push(model);
            }
        }
        out
    }

    /// The indexes, each once, in the order of the policy.
    pub fn distinct_indexes(&self) -> Vec<&str> {
        let mut out: Vec<&str> = Vec::new();
        for index in &self.indexes {
            if !out.contains(&index.as_str()) {
                out.push(index);
            }
        }
        out
    }

    /// Tell if the policy names types: their cuts need the `portal_type`
    /// of a rid.
    pub fn has_types(&self) -> bool {
        !self.types.is_empty()
    }

    /// Tell if a live text `text` of the type `portal_type` is cut into
    /// passages: its type has no `null`, and its cut gives at least one
    /// passage. A text of spaces only gives none.
    pub fn cuts(&self, portal_type: Option<&str>, text: &str) -> bool {
        if let Some(name) = portal_type
            && let Some(None) = self.types.get(name)
        {
            return false;
        }
        text.chars().any(|c| !c.is_whitespace())
    }
}

/// The name of the consumer of the feed of the follower of `model` for
/// `catalog` and the fingerprint `fingerprint` (ADR 0071, section 6). The
/// follower adds the fingerprint of its provider to it (`consumer_of`).
pub fn consumer(catalog: u64, model: &str, fingerprint: u64) -> String {
    format!("zoe.vectors/{catalog:016x}/{model}/{fingerprint:016x}")
}

/// The name of the consumer of the follower, with the fingerprint
/// `provider` of the provider of the model in 8 hexadecimal digits (ADR
/// 0072, open point 5): at most 255 bytes.
pub fn consumer_of(catalog: u64, model: &str, fingerprint: u64, provider: u32) -> String {
    format!("{}/{provider:08x}", consumer(catalog, model, fingerprint))
}

/// Tell if `name` is a consumer of the follower for `catalog`, `model`
/// and `fingerprint`, with any provider.
pub fn is_consumer(name: &str, catalog: u64, model: &str, fingerprint: u64) -> bool {
    let Some(rest) = name.strip_prefix(&consumer(catalog, model, fingerprint)) else {
        return false;
    };
    match rest.strip_prefix('/') {
        Some(provider) => provider.len() == 8 && provider.bytes().all(|b| b.is_ascii_hexdigit()),
        None => rest.is_empty(),
    }
}

/// The fingerprint of the provider in `name`, a consumer of the follower
/// for `catalog`, `model` and `fingerprint`. `None` for another name, and
/// for a name with no provider.
pub fn provider_of(name: &str, catalog: u64, model: &str, fingerprint: u64) -> Option<u32> {
    let rest = name.strip_prefix(&consumer(catalog, model, fingerprint))?;
    let provider = rest.strip_prefix('/')?;
    if provider.len() != 8 || !provider.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u32::from_str_radix(provider, 16).ok()
}

/// The fingerprint of an index with the vectors of the provider `provider`
/// for the policy of the fingerprint `policy`, as the file of `builtin` and
/// a backend outside the process keep it (ADR 0073): the xxh3-64 hash, seed
/// 0, of the fingerprint of the policy in 8 bytes, then that of the provider
/// in 4 bytes, both big-endian. With no known provider, the 4 bytes are not
/// there.
pub fn index_fingerprint(policy: u64, provider: Option<u32>) -> u64 {
    let mut bytes = policy.to_be_bytes().to_vec();
    if let Some(provider) = provider {
        bytes.extend_from_slice(&provider.to_be_bytes());
    }
    xxh3_64(&bytes)
}

fn strings(value: &Json, key: &str, most: usize) -> Result<Vec<String>, String> {
    let Json::Array(items) = value else {
        return Err(format!("{key}: not a list"));
    };
    items
        .iter()
        .map(|item| match item.as_str() {
            Some(s) if !s.is_empty() && s.len() <= most => Ok(s.to_owned()),
            _ => Err(format!(
                "{key}: an id that is not 1 to {most} bytes of text"
            )),
        })
        .collect()
}

fn count(value: &Json, key: &str) -> Result<u64, String> {
    value
        .as_u64()
        .ok_or_else(|| format!("{key}: not an integer of 0 or more"))
}

fn size(value: &Json, key: &str) -> Result<u64, String> {
    match value.as_u64() {
        Some(n) if n >= 1 => Ok(n),
        _ => Err(format!("{key}: not an integer of 1 or more")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_fill_the_fingerprint_and_the_models_stay_out() {
        let a = Policy::parse(br#"{"models": ["m"]}"#).unwrap();
        let b = Policy::parse(
            br#"{"models": ["n", "m"], "indexes": ["SearchableText"], "size": 1000,
                 "overlap": 200, "encoding": "f16"}"#,
        )
        .unwrap();
        assert_eq!(a.fingerprint, b.fingerprint);
        assert_eq!(
            a.fingerprint_text(),
            r#"{"cut":1,"encoding":"f16","indexes":["SearchableText"],"overlap":200,"size":1000,"types":{}}"#
        );
        let c = Policy::parse(br#"{"models": ["m"], "size": 500}"#).unwrap();
        assert_ne!(a.fingerprint, c.fingerprint);
    }

    #[test]
    fn a_key_or_a_value_out_of_the_table_makes_the_policy_invalid() {
        for bad in [
            &br#"{"models": []}"#[..],
            br#"{"models": ["m"], "colour": 1}"#,
            br#"{"models": ["m"], "size": 0}"#,
            br#"{"models": ["m"], "encoding": "f64"}"#,
            br#"{"models": ["m"], "types": {"File": {"depth": 1}}}"#,
            br#"{"models": ["a", "b", "c", "d", "e"]}"#,
            br#"{"indexes": ["SearchableText"]}"#,
            b"not json",
        ] {
            assert!(
                Policy::parse(bad).is_err(),
                "{}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn the_name_of_a_consumer_gives_its_provider() {
        let name = consumer_of(7, "m", 9, 0xab);
        assert_eq!(provider_of(&name, 7, "m", 9), Some(0xab));
        assert_eq!(provider_of(&name, 7, "m", 10), None);
        assert_eq!(provider_of(&name, 7, "n", 9), None);
        assert_eq!(provider_of(&consumer(7, "m", 9), 7, "m", 9), None);
        assert_eq!(provider_of(&format!("{name}0"), 7, "m", 9), None);
    }

    #[test]
    fn the_fingerprint_of_an_index_tells_its_policy_and_its_provider() {
        let all = [
            index_fingerprint(9, Some(1)),
            index_fingerprint(9, Some(2)),
            index_fingerprint(8, Some(1)),
            index_fingerprint(9, None),
            9,
        ];
        for (n, a) in all.iter().enumerate() {
            assert!(all[n + 1..].iter().all(|b| a != b), "{all:x?}");
        }
    }

    #[test]
    fn a_type_with_null_and_a_text_of_spaces_give_no_passage() {
        let p = Policy::parse(br#"{"models": ["m"], "types": {"Image": null}}"#).unwrap();
        assert!(p.cuts(None, "a text"));
        assert!(p.cuts(Some("Document"), "a text"));
        assert!(!p.cuts(Some("Image"), "a text"));
        assert!(!p.cuts(None, " \n\t "));
    }
}
