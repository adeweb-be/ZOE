//! The translation of a parse tree into a tantivy query in the enhanced
//! mode (ADR 0060, section 11), and the bound of its hits (section 12).
//!
//! A query reads the fields of its index and of the indexes of its boosts,
//! each with the weight of its index. A word matches in any of them; the
//! score is the sum of the BM25 scores of tantivy, each times its weight.
//!
//! - An atom matches any of its words. A word that the analyzer drops, a
//!   stop word, leaves the atom. An atom with no word left in any field
//!   matches every document, so an `and` leaves it out.
//! - An atom or a phrase can have no word left in the fields of one
//!   language, and words in the fields of another. An `and` then also
//!   takes each document with a word in a field of the first language, and
//!   adds no score for it. So a stop word leaves the query for the
//!   documents of its language, and the documents of another language need
//!   it. An `or` and the nots of an `and` read only the documents that hold
//!   the word.
//! - A phrase of two words reads the term of their pair. A longer phrase
//!   needs each of its pairs, and the positions of its words in a row.
//! - A glob matches the terms of its pattern with its literal parts
//!   folded. A pattern of one literal, alone or with a final `*`, also
//!   matches the analysed literal as an exact term. A match scores a
//!   constant, and the exact term adds its BM25 score. So `running*` finds
//!   the stem `run` and each term that starts with `running`, not
//!   `runway`. A document of the stem ranks above a document of the prefix
//!   alone.
//! - With fuzzy matching, a word also matches the terms at the edit
//!   distance of the settings, with a constant score.
//! - `and` needs each item and none of the nots, and at least one item
//!   whose words the document holds; `or` needs any item.

use std::collections::HashMap;
use tantivy::fieldnorm::FieldNormReader;
use tantivy::query::{
    BooleanQuery, BoostQuery, ConstScoreQuery, EmptyQuery, EnableScoring, Explanation,
    FuzzyTermQuery, Occur, PhraseQuery, Query, RegexQuery, Scorer, TermQuery, Weight,
};

use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DocId, DocSet, Score, Searcher, SegmentReader, TERMINATED, Term};

use super::analysis::{self, GlobChar, GlobPart};
use super::clause::Node;
use super::index::{Analyzers, LangFields, pairs_of};

/// One field that a query reads, with its weight.
#[derive(Clone, Debug)]
pub struct Read {
    /// The fields.
    pub field: LangFields,
    /// The weight of its index.
    pub weight: f32,
}

/// A glob in the language of one field: the positions of its folded form
/// and of its exact stem, and their regular expression.
#[derive(Clone, Debug)]
pub struct Glob {
    /// The positions of each form, each form once.
    pub forms: Vec<Vec<GlobChar>>,
    /// The regular expression of the forms.
    pub regex: String,
    /// The analysed literal of a pattern of one literal, alone or with a
    /// final `*`, when the analyzer gives one word: an exact term that
    /// adds its BM25 score.
    pub stem: Option<String>,
}

impl Glob {
    /// Tell if `word`, a term of the field, matches one of the forms.
    pub fn matches(&self, word: &str) -> bool {
        self.forms.iter().any(|f| analysis::glob_matches(f, word))
    }
}

/// The translator of one query.
pub struct Translator<'a> {
    reads: &'a [Read],
    analyzers: Analyzers,
    fuzzy: u8,
    globs: HashMap<(Field, String), Option<Glob>>,
}

impl<'a> Translator<'a> {
    /// A translator over `reads`, with the edit distance `fuzzy`.
    pub fn new(reads: &'a [Read], fuzzy: u8) -> Translator<'a> {
        Translator {
            reads,
            analyzers: Analyzers::default(),
            fuzzy,
            globs: HashMap::new(),
        }
    }

    /// The terms of `words` in the language of `read`.
    pub fn terms(&mut self, read: &Read, words: &[String]) -> Vec<String> {
        words
            .iter()
            .flat_map(|w| self.analyzers.words(&read.field.language, w))
            .collect()
    }

    /// The glob `pattern` in the language of `read`, or `None` when tantivy
    /// refuses its regular expression: then neither the index nor the text
    /// overlay matches it.
    pub fn glob(&mut self, read: &Read, pattern: &str) -> Option<Glob> {
        let key = (read.field.text, pattern.to_owned());
        if let Some(found) = self.globs.get(&key) {
            return found.clone();
        }
        let parts = analysis::glob_parts(pattern);
        let folded = analysis::glob_chars(&parts, analysis::fold);
        let stem = match parts.as_slice() {
            [GlobPart::Lit(literal)] | [GlobPart::Lit(literal), GlobPart::Any] => {
                match self
                    .analyzers
                    .words(&read.field.language, literal)
                    .as_slice()
                {
                    [one] => Some(one.clone()),
                    _ => None,
                }
            }
            _ => None,
        };
        let mut forms = vec![folded];
        if let Some(stem) = &stem
            && !analysis::glob_matches(&forms[0], stem)
        {
            forms.push(stem.chars().map(GlobChar::Char).collect());
        }
        let regex = match forms.as_slice() {
            [one] => analysis::glob_regex(one),
            many => many
                .iter()
                .map(|f| format!("({})", analysis::glob_regex(f)))
                .collect::<Vec<_>>()
                .join("|"),
        };
        let glob = RegexQuery::from_pattern(&regex, read.field.text)
            .is_ok()
            .then_some(Glob { forms, regex, stem });
        self.globs.insert(key, glob.clone());
        glob
    }

    fn term_query(&self, read: &Read, term: &str) -> Box<dyn Query> {
        let term = Term::from_field_text(read.field.text, term);
        let exact: Box<dyn Query> =
            Box::new(TermQuery::new(term.clone(), IndexRecordOption::WithFreqs));
        if self.fuzzy == 0 {
            return exact;
        }
        let fuzzy: Box<dyn Query> = Box::new(FuzzyTermQuery::new(term, self.fuzzy, true));
        Box::new(BooleanQuery::new(vec![
            (Occur::Should, exact),
            (Occur::Should, fuzzy),
        ]))
    }

    fn boosted(read: &Read, q: Box<dyn Query>) -> Box<dyn Query> {
        if read.weight == 1.0 {
            q
        } else {
            Box::new(BoostQuery::new(q, read.weight))
        }
    }

    /// The query of `glob` on the field of `read`: its forms with a
    /// constant score of 1, plus the BM25 score of its exact stem.
    fn glob_query(read: &Read, glob: Glob) -> Box<dyn Query> {
        let Ok(forms) = RegexQuery::from_pattern(&glob.regex, read.field.text) else {
            return Box::new(EmptyQuery);
        };
        let forms: Box<dyn Query> = Box::new(forms);
        let Some(stem) = glob.stem else {
            return forms;
        };
        let term = Term::from_field_text(read.field.text, &stem);
        let stem: Box<dyn Query> = Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs));
        Self::any(vec![forms, stem])
    }

    fn any(clauses: Vec<Box<dyn Query>>) -> Box<dyn Query> {
        Box::new(BooleanQuery::new(
            clauses.into_iter().map(|q| (Occur::Should, q)).collect(),
        ))
    }

    /// The fields whose analyzer leaves no word of `node`, an atom or a
    /// phrase. A node of another kind gives none.
    fn dropped(&mut self, node: &Node) -> Vec<Field> {
        let (Node::Atom { words } | Node::Phrase { words }) = node else {
            return Vec::new();
        };
        let mut fields = Vec::new();
        for read in self.reads {
            if self.terms(read, words).is_empty() {
                fields.push(read.field.text);
            }
        }
        fields
    }

    /// The query of `node`, or `None` when it matches every document.
    pub fn translate(&mut self, node: &Node) -> Option<Box<dyn Query>> {
        match node {
            Node::Atom { words } => {
                let mut across = Vec::new();
                for read in self.reads {
                    let terms = self.terms(read, words);
                    if terms.is_empty() {
                        continue;
                    }
                    let clauses = terms.iter().map(|t| self.term_query(read, t)).collect();
                    across.push(Self::boosted(read, Self::any(clauses)));
                }
                if across.is_empty() {
                    return None;
                }
                Some(Self::any(across))
            }
            Node::Phrase { words } => {
                let mut across = Vec::new();
                let mut any_terms = false;
                for read in self.reads {
                    let terms = self.terms(read, words);
                    let q: Box<dyn Query> = match terms.len() {
                        0 => continue,
                        1 => self.term_query(read, &terms[0]),
                        _ => {
                            let mut must: Vec<(Occur, Box<dyn Query>)> = pairs_of(&terms)
                                .iter()
                                .map(|p| {
                                    let t = Term::from_field_text(read.field.pairs, p);
                                    let q: Box<dyn Query> =
                                        Box::new(TermQuery::new(t, IndexRecordOption::WithFreqs));
                                    (Occur::Must, q)
                                })
                                .collect();
                            if terms.len() > 2 {
                                let ts = terms
                                    .iter()
                                    .map(|t| Term::from_field_text(read.field.text, t))
                                    .collect();
                                must.push((Occur::Must, Box::new(PhraseQuery::new(ts))));
                            }
                            Box::new(BooleanQuery::new(must))
                        }
                    };
                    any_terms = true;
                    across.push(Self::boosted(read, q));
                }
                if !any_terms {
                    return None;
                }
                Some(Self::any(across))
            }
            Node::Glob { pattern } => {
                let mut across = Vec::new();
                for read in self.reads {
                    let q = match self.glob(read, pattern) {
                        Some(glob) => Self::glob_query(read, glob),
                        None => Box::new(EmptyQuery),
                    };
                    across.push(Self::boosted(read, q));
                }
                Some(Self::any(across))
            }
            Node::And { items, nots } => {
                let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::new();
                // The items that a language leaves out.
                let mut partial: Vec<Box<dyn Query>> = Vec::new();
                for n in items {
                    let Some(q) = self.translate(n) else {
                        continue;
                    };
                    let dropped = self.dropped(n);
                    if dropped.is_empty() {
                        clauses.push((Occur::Must, q));
                    } else {
                        partial.push(q.box_clone());
                        clauses.push((Occur::Must, Box::new(OrInFields { q, fields: dropped })));
                    }
                }
                if clauses.is_empty() {
                    return Some(Box::new(EmptyQuery));
                }
                if partial.len() == clauses.len() {
                    // No item needs a word in each language: a document
                    // must hold the words of one item.
                    let any = ConstScoreQuery::new(Self::any(partial), 0.0);
                    clauses.push((Occur::Must, Box::new(any)));
                }
                let excluded: Vec<_> = nots
                    .iter()
                    .filter_map(|n| self.translate(n).map(|q| (Occur::MustNot, q)))
                    .collect();
                clauses.extend(excluded);
                Some(Box::new(BooleanQuery::new(clauses)))
            }
            Node::Or { items } => {
                let clauses: Vec<_> = items.iter().filter_map(|n| self.translate(n)).collect();
                if clauses.is_empty() {
                    return Some(Box::new(EmptyQuery));
                }
                Some(Self::any(clauses))
            }
        }
    }

    /// The bound of the hits of `node` on `searcher`, from the document
    /// frequencies of its words: a word gives its frequency, a phrase the
    /// least of its words, `or` the sum. `and` gives the least of the items
    /// that each document needs, or the sum of its items when a language
    /// leaves each of them out. A glob and fuzzy matching have no bound:
    /// `None`. A node that matches every document has no bound either.
    pub fn bound(&mut self, searcher: &Searcher, node: &Node) -> Option<u64> {
        if self.fuzzy > 0 {
            return None;
        }
        match node {
            Node::Atom { words } => {
                let mut sum = 0u64;
                let mut any = false;
                for read in self.reads {
                    for t in self.terms(read, words) {
                        any = true;
                        let term = Term::from_field_text(read.field.text, &t);
                        sum = sum.saturating_add(searcher.doc_freq(&term).unwrap_or(u64::MAX / 4));
                    }
                }
                any.then_some(sum)
            }
            Node::Phrase { words } => {
                let mut sum = 0u64;
                let mut any = false;
                for read in self.reads {
                    let terms = self.terms(read, words);
                    let least = match terms.len() {
                        0 => continue,
                        1 => searcher.doc_freq(&Term::from_field_text(read.field.text, &terms[0])),
                        _ => pairs_of(&terms)
                            .iter()
                            .map(|p| searcher.doc_freq(&Term::from_field_text(read.field.pairs, p)))
                            .try_fold(u64::MAX, |m, d| d.map(|d| m.min(d))),
                    };
                    any = true;
                    sum = sum.saturating_add(least.unwrap_or(u64::MAX / 4));
                }
                any.then_some(sum)
            }
            Node::Glob { .. } => None,
            Node::And { items, .. } => {
                let mut least: Option<u64> = None;
                let mut partial: Option<u64> = None;
                let mut needed = false;
                for n in items {
                    let dropped = self.dropped(n);
                    let bound = self.bound(searcher, n);
                    if dropped.is_empty() {
                        needed = true;
                        least = least.into_iter().chain(bound).min();
                    } else if let Some(bound) = bound {
                        partial = Some(partial.unwrap_or(0).saturating_add(bound));
                    }
                }
                if needed { least } else { partial }
            }
            Node::Or { items } => {
                let mut sum = 0u64;
                for n in items {
                    sum = sum.saturating_add(self.bound(searcher, n)?);
                }
                Some(sum)
            }
        }
    }
}

/// A query that matches the documents of `q`, and each document with a word
/// in one of `fields`. A document outside `q` has the score 0.
#[derive(Debug)]
struct OrInFields {
    q: Box<dyn Query>,
    fields: Vec<Field>,
}

impl Clone for OrInFields {
    fn clone(&self) -> OrInFields {
        OrInFields {
            q: self.q.box_clone(),
            fields: self.fields.clone(),
        }
    }
}

impl Query for OrInFields {
    fn weight(&self, scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        Ok(Box::new(OrInFieldsWeight {
            weight: self.q.weight(scoring)?,
            fields: self.fields.clone(),
        }))
    }

    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a Term, bool)) {
        self.q.query_terms(visitor);
    }
}

struct OrInFieldsWeight {
    weight: Box<dyn Weight>,
    fields: Vec<Field>,
}

impl Weight for OrInFieldsWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        let mut norms = Vec::new();
        for field in &self.fields {
            norms.extend(reader.fieldnorms_readers().get_field(*field)?);
        }
        let mut scorer = OrInFieldsScorer {
            scorer: self.weight.scorer(reader, boost)?,
            norms,
            max_doc: reader.max_doc(),
            doc: 0,
        };
        scorer.move_to(0);
        Ok(Box::new(scorer))
    }

    fn explain(&self, _reader: &SegmentReader, _doc: DocId) -> tantivy::Result<Explanation> {
        Ok(Explanation::new("a word in one of the fields", 0.0))
    }
}

/// The documents of `scorer`, and those whose norm in one of `norms` is
/// above 0. The norm of a field is 0 only for a document with no word in it.
struct OrInFieldsScorer {
    scorer: Box<dyn Scorer>,
    norms: Vec<FieldNormReader>,
    max_doc: DocId,
    doc: DocId,
}

impl OrInFieldsScorer {
    /// Go to the first document of the set at or after `target`.
    fn move_to(&mut self, target: DocId) -> DocId {
        let mut found = self.scorer.doc();
        if found < target {
            found = self.scorer.seek(target);
        }
        self.doc = (target..found.min(self.max_doc))
            .find(|doc| self.norms.iter().any(|n| n.fieldnorm_id(*doc) > 0))
            .unwrap_or(found);
        self.doc
    }
}

impl DocSet for OrInFieldsScorer {
    fn advance(&mut self) -> DocId {
        if self.doc == TERMINATED {
            return TERMINATED;
        }
        self.move_to(self.doc + 1)
    }

    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.doc {
            return self.doc;
        }
        self.move_to(target)
    }

    fn doc(&self) -> DocId {
        self.doc
    }

    fn size_hint(&self) -> u32 {
        self.max_doc
    }
}

impl Scorer for OrInFieldsScorer {
    fn score(&mut self) -> Score {
        if self.scorer.doc() == self.doc {
            self.scorer.score()
        } else {
            0.0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::index;
    use super::super::settings::Mode;
    use super::*;
    use tantivy::collector::Count;

    fn atom(word: &str) -> Node {
        Node::Atom {
            words: vec![word.to_owned()],
        }
    }

    fn and(items: &[&str], nots: &[&str]) -> Node {
        Node::And {
            items: items.iter().map(|w| atom(w)).collect(),
            nots: nots.iter().map(|w| atom(w)).collect(),
        }
    }

    #[test]
    fn the_bound_of_a_query_with_a_stop_word_is_never_below_its_hits() {
        let languages = vec!["en".to_owned(), "fr".to_owned()];
        let (schema, fields) = index::schema(&vec![("T".into(), Mode::Enhanced, languages)]);
        let created = tantivy::Index::create_in_ram(schema);
        let mut writer = created.writer_with_num_threads(1, 15_000_000).unwrap();
        let mut analyzers = Analyzers::default();
        let texts = [
            ("en", "the report"),
            ("en", "a report of the board"),
            ("en", "the board"),
            ("fr", "le rapport"),
            ("fr", "le the"),
            ("fr", "un rapport"),
        ];
        for (rid, (language, text)) in texts.iter().enumerate() {
            let text = ("T".to_owned(), (*language).to_owned(), (*text).to_owned());
            let doc = index::document(&fields, &mut analyzers, rid as i32, &[text]);
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();
        let searcher = created.reader().unwrap().searcher();
        let reads: Vec<Read> = fields
            .of("T", None)
            .into_iter()
            .map(|field| Read { field, weight: 1.0 })
            .collect();
        let mut translator = Translator::new(&reads, 0);
        // Each query with its hits and its bound. The bound of an `and` whose
        // items all leave the query for a language is their sum.
        for (node, hits, bound) in [
            (and(&["the", "report"], &[]), 2, Some(2)),
            (and(&["the", "report"], &["board"]), 1, Some(2)),
            (and(&["le", "rapport"], &[]), 2, Some(2)),
            (and(&["the", "le"], &[]), 1, Some(1)),
            (and(&["the"], &[]), 1, Some(1)),
            (and(&["on"], &[]), 0, None),
            (atom("the"), 1, Some(1)),
        ] {
            let q = translator.translate(&node).unwrap();
            assert_eq!(searcher.search(&q, &Count).unwrap(), hits, "{node:?}");
            assert_eq!(translator.bound(&searcher, &node), bound, "{node:?}");
        }
    }
}
