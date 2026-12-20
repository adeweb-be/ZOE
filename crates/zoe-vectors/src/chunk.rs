//! The cut of a text into passages (ADR 0071, section 1), version 1.
//!
//! A passage holds at most `size` characters (Unicode scalar values) of the
//! text. It ends after the last end of a sentence in the second half of its
//! window, else at the last space there, else at the window. The next
//! passage starts `overlap` characters before the end of the passage before
//! it, then moves forward to the start of the next word. A passage starts
//! and ends at no space. The cut reads no language.
//!
//! A passage is two byte offsets into the UTF-8 text, so the text of a
//! passage is a slice of the text of its delta. The same text, the same
//! size, the same overlap and the same version give the same passages.

use std::ops::Range;

use crate::policy::{Cut, Policy};

/// The version of the cut. A build that changes the cut takes the next
/// version: the version is part of the fingerprint of a policy.
pub const VERSION: u64 = crate::policy::CUT_VERSION;

/// Tell if `c` ends a sentence, when a space or the end of the text comes
/// after it.
fn ends_sentence(c: char) -> bool {
    matches!(c, '.' | '!' | '?' | '\n' | '。' | '！' | '？')
}

/// Cut `text` into passages of at most `size` characters, of which two
/// passages share `overlap`. A size of 0 counts as 1, and an overlap above
/// half the size counts as half the size. Return the byte offsets of each
/// passage, in order: its start, and the end after its last byte. An empty
/// text and a text of spaces only give no passage.
pub fn passages(text: &str, size: u64, overlap: u64) -> Vec<Range<usize>> {
    let size = usize::try_from(size).unwrap_or(usize::MAX).max(1);
    let overlap = usize::try_from(overlap).unwrap_or(usize::MAX).min(size / 2);
    let chars: Vec<(usize, char)> = text.char_indices().collect();
    let n = chars.len();
    let byte = |i: usize| if i < n { chars[i].0 } else { text.len() };
    let space = |i: usize| chars[i].1.is_whitespace();
    let mut out = Vec::new();
    let mut start = 0;
    while start < n && space(start) {
        start += 1;
    }
    while start < n {
        let cut = if n - start <= size {
            n
        } else {
            let limit = start + size;
            let half = start + size / 2;
            let sentence = (half..limit)
                .rev()
                .find(|&i| ends_sentence(chars[i].1) && (i + 1 == n || space(i + 1)))
                .map(|i| i + 1);
            let word = || (half..limit).rev().find(|&i| space(i));
            sentence.or_else(word).unwrap_or(limit)
        };
        let mut end = cut;
        while end > start && space(end - 1) {
            end -= 1;
        }
        if end > start {
            out.push(byte(start)..byte(end));
        }
        if cut >= n {
            break;
        }
        // The next passage starts at a word, `overlap` characters back.
        let mut next = cut.saturating_sub(overlap).max(start + 1);
        if next < cut && !space(next - 1) {
            while next < cut && !space(next) {
                next += 1;
            }
        }
        while next < n && space(next) {
            next += 1;
        }
        start = next;
    }
    out
}

/// The cut of a text of the type `portal_type` in `policy`, or `None` for
/// a type with `null`, which gets no passage. A text with no type, and a
/// type that the policy does not name, take the cut of the catalog.
pub fn cut_of(policy: &Policy, portal_type: Option<&str>) -> Option<Cut> {
    match portal_type.and_then(|t| policy.types.get(t)) {
        Some(own) => *own,
        None => Some(policy.cut),
    }
}

/// Cut `text`, a text of the type `portal_type`, with the cut that
/// `policy` gives it.
pub fn of_policy(policy: &Policy, portal_type: Option<&str>, text: &str) -> Vec<Range<usize>> {
    match cut_of(policy, portal_type) {
        Some(cut) => passages(text, cut.size, cut.overlap),
        None => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_short_text_is_one_passage_without_its_spaces() {
        let text = "  Abc def. Ghi  ";
        let cut = passages(text, 1_000, 200);
        assert_eq!(cut.len(), 1);
        assert_eq!(&text[cut[0].clone()], "Abc def. Ghi");
    }

    #[test]
    fn a_size_of_0_counts_as_1() {
        let cut = passages("ab", 0, 0);
        assert_eq!(cut, vec![0..1, 1..2]);
    }
}
