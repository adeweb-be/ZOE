//! The declarations of `ZOE format 5` and of `ZOE format 6` that make an
//! open refuse a store (ADR 0067, section 3; ADR 0071, section "What
//! format 6 declares"). This module is a red zone.
//!
//! A build without a mechanism never gives data from a row, a table, a
//! frame or an op of that mechanism. This build has every mechanism of
//! format 5 and of format 6 (`Mechanism::built`). The open of a fork reads
//! the fork rows (`crate::fork::ForkInfo`), and every open reads the
//! headers of the retention windows (`crate::redb`). An encrypted store
//! that holds the table `vectors` fails every open with `Format`: an
//! encrypted store takes no vector (ADR 0071). A build that lacks a
//! mechanism refuses every open of a store that holds a declared `meta`
//! row, the ephemeral marker or a declared table of that mechanism, with
//! `Format`, and the message names the mechanism. A store holds a `meta` row when
//! its key is in `meta`, whatever its value. It holds a table when the
//! table exists, also when the table holds no row. It holds the ephemeral
//! marker when `kv_ephemeral` has a row with the empty key
//! (`fork::is_marker_key`).
//! Each declaration refuses the open by itself.
//!
//! The open reads the row `format` first. Then it checks `ROWS` in their
//! order, then `MARKER`, then the tables in the order of their tags:
//! `VECTORS`, then `TABLES` (`tables`). The first declaration of a
//! mechanism that the build does not have gives the refusal.

use super::{FORMAT_5_NAME, FORMAT_6_NAME, KeySpace, fork, outbox, seal, vectors, window};

/// A mechanism of phase 7 or of phase 8. The card of each mechanism
/// removes its refusal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mechanism {
    /// Encryption at rest (ADR 0065).
    Encryption,
    /// Forks (ADR 0063).
    Forks,
    /// The outbox (ADR 0064).
    Outbox,
    /// The derivations (ADR 0064).
    Derivations,
    /// The retention window of a pack (ADR 0066).
    RetentionWindow,
    /// The marks of the revisions (ADR 0066).
    Marks,
    /// The kept revisions (ADR 0066).
    KeptRevisions,
    /// The vectors (ADR 0071).
    Vectors,
}

impl Mechanism {
    /// Return the name of the mechanism, as a refusal names it.
    pub const fn name(self) -> &'static str {
        match self {
            Mechanism::Encryption => "encryption at rest",
            Mechanism::Forks => "forks",
            Mechanism::Outbox => "the outbox",
            Mechanism::Derivations => "the derivations",
            Mechanism::RetentionWindow => "the retention window",
            Mechanism::Marks => "the marks",
            Mechanism::KeptRevisions => "the kept revisions",
            Mechanism::Vectors => "the vectors",
        }
    }

    /// Return the name of the format that declares the mechanism: format 6
    /// for the vectors, format 5 for each mechanism of phase 7.
    pub const fn format(self) -> &'static [u8] {
        match self {
            Mechanism::Vectors => FORMAT_6_NAME,
            _ => FORMAT_5_NAME,
        }
    }

    /// Tell if this build has the mechanism. An open does not refuse a
    /// declaration of such a mechanism.
    pub const fn built(self) -> bool {
        matches!(
            self,
            Mechanism::Forks
                | Mechanism::Outbox
                | Mechanism::Derivations
                | Mechanism::Encryption
                | Mechanism::RetentionWindow
                | Mechanism::Marks
                | Mechanism::KeptRevisions
                | Mechanism::Vectors
        )
    }
}

/// The kind of a declaration that a store can hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Held {
    /// A row of `meta`.
    Row,
    /// The ephemeral marker, a row of `kv_ephemeral`.
    Marker,
    /// A table.
    Table,
}

/// A declaration that a store can hold, and its mechanism.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Declared {
    /// What the store holds.
    pub held: Held,
    /// The key of the `meta` row, the name of the table, or `marker` for
    /// the ephemeral marker.
    pub name: &'static str,
    /// The mechanism that uses the declaration.
    pub mechanism: Mechanism,
}

impl Declared {
    const fn row(name: &'static str, mechanism: Mechanism) -> Self {
        Self {
            held: Held::Row,
            name,
            mechanism,
        }
    }

    const fn table(name: &'static str, mechanism: Mechanism) -> Self {
        Self {
            held: Held::Table,
            name,
            mechanism,
        }
    }

    /// Return the text of the refusal of a store that holds the
    /// declaration.
    pub fn refusal(&self) -> String {
        let what = match self.held {
            Held::Row => format!("the row `{}` of `meta`", self.name),
            Held::Marker => "an ephemeral marker in `kv_ephemeral`".to_owned(),
            Held::Table => format!("the table `{}`", self.name),
        };
        format!(
            "the store holds {what}, a declaration of {}, and this build does not have {}",
            String::from_utf8_lossy(self.mechanism.format()),
            self.mechanism.name()
        )
    }
}

/// The declared `meta` rows, in the order of the refusals: the row
/// `encryption` first, because a build that cannot open a seal reads
/// nothing more of the store, then the rows of a fork.
pub const ROWS: [Declared; 6] = [
    Declared::row(seal::ENCRYPTION, Mechanism::Encryption),
    Declared::row(fork::FORK_BASE, Mechanism::Forks),
    Declared::row(fork::FORK_TID, Mechanism::Forks),
    Declared::row(fork::FORK_BASE_TXN, Mechanism::Forks),
    Declared::row(fork::FORK_BRANCH, Mechanism::Forks),
    Declared::row(fork::FORK_BASE_BLOB_DIR, Mechanism::Forks),
];

/// The ephemeral marker of a fork. The open checks it after the rows.
pub const MARKER: Declared = Declared {
    held: Held::Marker,
    name: "marker",
    mechanism: Mechanism::Forks,
};

/// The table that format 6 declares, with the key space of its frames.
/// Its tag comes before the tags of `TABLES`, so the open checks it first.
pub const VECTORS: (Declared, KeySpace) = (
    Declared::table(vectors::VECTORS, Mechanism::Vectors),
    KeySpace::Vectors,
);

/// The tables that format 5 declares, with the key space of their frames,
/// in the order of their tags.
pub const TABLES: [(Declared, KeySpace); 6] = [
    (
        Declared::table(outbox::MESSAGES, Mechanism::Outbox),
        KeySpace::Outbox,
    ),
    (
        Declared::table(outbox::CONSUMERS, Mechanism::Outbox),
        KeySpace::OutboxConsumers,
    ),
    (
        Declared::table(outbox::DERIVATIONS, Mechanism::Derivations),
        KeySpace::Derivations,
    ),
    (
        Declared::table(window::WINDOW, Mechanism::RetentionWindow),
        KeySpace::PackWindow,
    ),
    (
        Declared::table(window::MARKS, Mechanism::Marks),
        KeySpace::PackMarks,
    ),
    (
        Declared::table(window::KEPT, Mechanism::KeptRevisions),
        KeySpace::PackKept,
    ),
];

/// Return every declared table, with the key space of its frames, in the
/// order of the refusals: the order of their tags, `VECTORS` first.
pub fn tables() -> impl Iterator<Item = (Declared, KeySpace)> {
    std::iter::once(VECTORS).chain(TABLES)
}

/// Return the mechanism of the op `kind` of an entry of the log that
/// format 5 declares: 10 a message, 11 a mark, 12 the removal of a mark.
/// Any other kind gives `None`. This build reads the three of them
/// (`wal::OpKind`). An op that breaks a rule of the format fails the open
/// that reads it, and the message names its mechanism.
pub const fn op(kind: u8) -> Option<Mechanism> {
    match kind {
        10 => Some(Mechanism::Outbox),
        11 | 12 => Some(Mechanism::Marks),
        _ => None,
    }
}

/// The format of a store, as `Store::stored_format` reads it: the name in
/// the row `format`, and the declarations that the store holds, in the
/// order of the refusals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredFormat {
    /// The name in the row `format`, as UTF-8 with the bytes that do not
    /// decode replaced.
    pub name: String,
    /// The declarations that the store holds.
    pub held: Vec<Declared>,
}
