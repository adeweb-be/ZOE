//! The rows of the follower in `outbox_consumers`: the consumer of each
//! lane, and the marks of the passes (ADR 0072, amendment "the marks of a
//! pass").
//!
//! A mark names a provider whose vectors the store can hold for one catalog
//! and one model id. It is a consumer of the topic `zoe.vectors`. No message
//! goes to that topic, so a mark holds no transaction row through a pack,
//! and the sweep never drops it.

use std::collections::BTreeSet;

use zoe_core::{Consumer, Store, ZoeError};

use super::Name;

/// The topic of the marks.
pub const MARKS: &str = "zoe.vectors";

/// The name of the mark of `provider` for `catalog` and `model`: the oid of
/// the catalog in 16 hexadecimal digits, `/`, the model id, `/`, and the
/// fingerprint of the provider in 8 hexadecimal digits.
pub fn mark(catalog: u64, model: &str, provider: u32) -> String {
    format!("{catalog:016x}/{model}/{provider:08x}")
}

/// Make the next round of the follower look at each text of each lane of
/// `store` again. It embeds only the texts without a vector. A server calls
/// it before it takes the place of the leader that embedded (ADR 0075): its
/// store can lack vectors that the leader wrote for older texts.
///
/// The call writes a mark for the provider of each consumer, in a write with
/// a sync. A lane with a mark runs a pass, and a pass skips the texts that
/// have the vectors of its own provider. The consumers stay, so an index
/// still knows its provider and answers its queries.
pub fn look_again(store: &Store) -> Result<(), ZoeError> {
    let consumers = store.outbox_consumers()?;
    for row in rows(&consumers).iter().filter(|row| !row.is_mark()) {
        let mark = mark(row.catalog, &row.model, row.provider);
        store.outbox_subscribe(MARKS, &mark)?;
    }
    Ok(())
}

/// The catalog, the model id and the provider of the mark `name`, or `None`
/// for a name that the follower does not write.
fn parse(name: &str) -> Option<(u64, String, u32)> {
    let (catalog, rest) = name.split_once('/')?;
    let (model, provider) = rest.rsplit_once('/')?;
    if catalog.len() != 16 || model.is_empty() || provider.len() != 8 {
        return None;
    }
    Some((
        u64::from_str_radix(catalog, 16).ok()?,
        model.to_owned(),
        u32::from_str_radix(provider, 16).ok()?,
    ))
}

/// A consumer or a mark of the follower.
pub(crate) struct Row<'a> {
    /// The oid of the catalog.
    pub(crate) catalog: u64,
    /// The model id.
    pub(crate) model: String,
    /// The fingerprint of the provider.
    pub(crate) provider: u32,
    /// The row.
    pub(crate) row: &'a Consumer,
}

impl Row<'_> {
    /// Tell if the row is a mark.
    pub(crate) fn is_mark(&self) -> bool {
        !self.row.topic.is_empty()
    }

    /// Remove the row, in a write with a sync.
    pub(crate) fn remove(&self, store: &Store) -> Result<(), ZoeError> {
        if self.is_mark() {
            store.outbox_unsubscribe(MARKS, &self.row.name)?;
        } else {
            store.feed_unsubscribe(&self.row.name)?;
        }
        Ok(())
    }
}

/// The rows of the follower among `consumers`, in any state.
pub(crate) fn rows(consumers: &[Consumer]) -> Vec<Row<'_>> {
    consumers
        .iter()
        .filter_map(|row| {
            let (catalog, model, provider) = match row.topic.as_str() {
                "" => Name::parse(&row.name).map(|n| (n.catalog, n.model, n.provider)),
                MARKS => parse(&row.name),
                _ => None,
            }?;
            Some(Row {
                catalog,
                model,
                provider,
                row,
            })
        })
        .collect()
}

/// The rows of the follower for `catalog` and `model` among `consumers`.
pub(crate) fn rows_of<'a>(consumers: &'a [Consumer], catalog: u64, model: &str) -> Vec<Row<'a>> {
    let mut rows = rows(consumers);
    rows.retain(|r| r.catalog == catalog && r.model == model);
    rows
}

/// The providers whose vectors the store can hold for `catalog` and
/// `model`, as the rows of the follower among `consumers` name them.
pub(crate) fn providers(consumers: &[Consumer], catalog: u64, model: &str) -> BTreeSet<u32> {
    rows_of(consumers, catalog, model)
        .iter()
        .map(|r| r.provider)
        .collect()
}

/// The provider whose vectors the store holds for `catalog` and `model`,
/// as the rows of the follower among `consumers` name it. `None` when no
/// row names one, or when the rows name more than one.
pub fn provider(consumers: &[Consumer], catalog: u64, model: &str) -> Option<u32> {
    let mut providers = providers(consumers, catalog, model).into_iter();
    providers.next().filter(|_| providers.next().is_none())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mark_reads_back_and_is_no_name_of_a_consumer() {
        let name = mark(0x2a, "org/model", 0xab);
        assert_eq!(name, "000000000000002a/org/model/000000ab");
        assert_eq!(parse(&name), Some((0x2a, "org/model".to_owned(), 0xab)));
        assert_eq!(Name::parse(&name), None);
        assert_eq!(parse("2a/m/000000ab"), None);
        assert_eq!(parse("000000000000002a//000000ab"), None);
        assert_eq!(parse("000000000000002a/m/ab"), None);
    }
}
