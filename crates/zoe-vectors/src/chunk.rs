//! The cut of a text into passages.
//!
//! A passage holds at most `size` characters (Unicode scalar values) of the
//! text. It ends after the last end of a sentence in the second half of its
//! window, else at the last space there, else at the window. The next
//! passage starts `overlap` characters before the end of the passage before
//! it, at the start of a word. A passage keeps byte offsets into the text,
//! so the text of a passage is a slice of the text of its delta.

/// How a text is cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunking {
    /// The most characters of a passage.
    pub size: usize,
    /// The characters that a passage shares with the passage before it.
    pub overlap: usize,
}

impl Default for Chunking {
    fn default() -> Self {
        Self {
            size: 1_000,
            overlap: 200,
        }
    }
}

/// One passage: byte offsets into its text, the end exclusive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    /// The byte offset of the first character.
    pub start: usize,
    /// The byte offset after the last character.
    pub end: usize,
}

/// Tell if `c` ends a sentence.
fn ends_sentence(c: char) -> bool {
    matches!(c, '.' | '!' | '?' | '\n' | '。' | '！' | '？')
}

/// Cut `text` into passages. An empty text, or a text of spaces only,
/// gives none.
pub fn passages(text: &str, chunking: Chunking) -> Vec<Span> {
    let size = chunking.size.max(1);
    let overlap = chunking.overlap.min(size / 2);
    let chars: Vec<(usize, char)> = text.char_indices().collect();
    let n = chars.len();
    let byte = |i: usize| if i < n { chars[i].0 } else { text.len() };
    let space = |i: usize| chars[i].1.is_whitespace();
    let mut spans = Vec::new();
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
            spans.push(Span {
                start: byte(start),
                end: byte(end),
            });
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
    spans
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(count: usize) -> String {
        (0..count)
            .map(|i| format!("w{i:04}"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    #[test]
    fn a_short_text_is_one_passage() {
        let text = "  Abc def. Ghi  ";
        let spans = passages(text, Chunking::default());
        assert_eq!(spans.len(), 1);
        assert_eq!(&text[spans[0].start..spans[0].end], "Abc def. Ghi");
    }

    #[test]
    fn an_empty_text_has_no_passage() {
        assert!(passages("", Chunking::default()).is_empty());
        assert!(passages("   ", Chunking::default()).is_empty());
    }

    #[test]
    fn passages_cut_at_words_and_overlap() {
        let text = words(1_000);
        let chunking = Chunking {
            size: 100,
            overlap: 20,
        };
        let spans = passages(&text, chunking);
        assert!(spans.len() > 50);
        for pair in spans.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            assert!(b.start < a.end, "the passages overlap");
            assert!(b.start > a.start, "the passages move on");
            assert!(text[a.start..a.end].chars().count() <= 100);
            assert!(
                text[b.start..].starts_with('w'),
                "a passage starts at a word"
            );
        }
        assert_eq!(spans.last().map(|s| s.end), Some(text.len()));
    }

    #[test]
    fn a_passage_prefers_the_end_of_a_sentence() {
        let text = format!("{}. {}", words(15), words(40));
        let spans = passages(
            &text,
            Chunking {
                size: 100,
                overlap: 0,
            },
        );
        assert!(text[spans[0].start..spans[0].end].ends_with('.'));
    }

    #[test]
    fn offsets_fall_on_characters() {
        let text = "é".repeat(2_500);
        for span in passages(&text, Chunking::default()) {
            assert!(text.is_char_boundary(span.start) && text.is_char_boundary(span.end));
        }
    }
}
