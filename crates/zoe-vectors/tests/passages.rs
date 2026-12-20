//! The cut of a text into passages, and the cut of each type of a policy
//! (ADR 0071, sections 1 and 2).

use std::ops::Range;

use zoe_vectors::chunk::{cut_of, of_policy, passages};
use zoe_vectors::policy::{Cut, Policy};

/// The texts of the passages of `text`.
fn texts<'a>(text: &'a str, cut: &[Range<usize>]) -> Vec<&'a str> {
    cut.iter().map(|p| &text[p.clone()]).collect()
}

/// A synthetic text of `words` words from a seed: words of 1 to 12
/// letters, some with an accent, with sentence ends, line ends and runs of
/// spaces.
fn synthetic(seed: u64, words: usize) -> String {
    let mut state = seed | 1;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let letters: Vec<char> = "abcdefghijklmnopqrstuvwxyzéàü".chars().collect();
    let mut text = String::new();
    for _ in 0..words {
        let len = 1 + (next() % 12) as usize;
        for _ in 0..len {
            text.push(letters[(next() % letters.len() as u64) as usize]);
        }
        match next() % 10 {
            0 => text.push_str(". "),
            1 => text.push_str("!\n"),
            2 => text.push_str("   "),
            3 => text.push('?'),
            _ => text.push(' '),
        }
    }
    text
}

/// The characters of `text` from the byte `from` to the byte `to`.
fn chars(text: &str, from: usize, to: usize) -> usize {
    text[from..to].chars().count()
}

#[test]
fn the_passages_cover_the_text_with_their_size_and_overlap() {
    for seed in 1..40 {
        let text = synthetic(seed, 400);
        for (size, overlap) in [(100, 20), (60, 0), (250, 50), (37, 18)] {
            let cut = passages(&text, size, overlap);
            assert!(!cut.is_empty());
            for p in &cut {
                assert!(chars(&text, p.start, p.end) as u64 <= size, "{p:?}");
            }
            // Each character that is not a space is in a passage.
            for (at, c) in text.char_indices() {
                if !c.is_whitespace() {
                    assert!(
                        cut.iter().any(|p| p.contains(&at)),
                        "seed {seed}, size {size}: the byte {at} is in no passage"
                    );
                }
            }
            // Two passages in a row share at most `overlap` characters,
            // and each one starts after the one before it.
            for pair in cut.windows(2) {
                assert!(pair[1].start > pair[0].start);
                if pair[1].start < pair[0].end {
                    assert!(chars(&text, pair[1].start, pair[0].end) as u64 <= overlap);
                }
            }
        }
    }
}

#[test]
fn two_passages_share_their_overlap_from_the_start_of_a_word() {
    let text = "one two three four five six seven";
    assert_eq!(
        texts(text, &passages(text, 15, 6)),
        ["one two three", "three four", "four five six", "six seven"]
    );
    assert_eq!(
        texts(text, &passages(text, 15, 0)),
        ["one two three", "four five six", "seven"]
    );
}

#[test]
fn a_passage_ends_after_a_sentence_in_the_second_half_of_its_window() {
    let text = "Abcdefghij klm. Nopqrstuv wxyz end";
    assert_eq!(
        texts(text, &passages(text, 20, 0)),
        ["Abcdefghij klm.", "Nopqrstuv wxyz end"]
    );
    // A sentence end needs a space or the end of the text after it.
    let text = "Abcdefghij klm.nopq rstuvwxyz";
    assert_eq!(
        texts(text, &passages(text, 20, 0)),
        ["Abcdefghij klm.nopq", "rstuvwxyz"]
    );
    // Each sentence end of ADR 0071 counts.
    for end in ['.', '!', '?', '。', '！', '？'] {
        let text = format!("Abcdefghij klm{end} Nopqrstuv wxyz end");
        let cut = passages(&text, 20, 0);
        assert_eq!(texts(&text, &cut)[0], format!("Abcdefghij klm{end}"));
    }
}

#[test]
fn a_passage_ends_at_a_space_when_no_sentence_ends_in_the_second_half() {
    let text = "Abcdefghij klmnopq rstuvwxyz";
    assert_eq!(
        texts(text, &passages(text, 20, 0)),
        ["Abcdefghij klmnopq", "rstuvwxyz"]
    );
    // A sentence end in the first half of the window does not count.
    let text = "Ab. cdefghijklmnopqrstuvwxyz";
    assert_eq!(
        texts(text, &passages(text, 20, 0)),
        ["Ab. cdefghijklmnopqr", "stuvwxyz"]
    );
}

#[test]
fn a_word_longer_than_the_window_is_cut_at_the_window() {
    let text = "a".repeat(50);
    assert_eq!(passages(&text, 20, 0), [0..20, 20..40, 40..50]);
    // The overlap starts at a word: a word longer than the window has no
    // start of a word in it.
    assert_eq!(passages(&text, 20, 5), [0..20, 20..40, 40..50]);
}

#[test]
fn the_size_counts_characters_and_the_offsets_count_bytes() {
    let text = "é".repeat(30);
    let cut = passages(&text, 10, 0);
    assert_eq!(cut, [0..20, 20..40, 40..60]);
    for p in &cut {
        assert!(text.is_char_boundary(p.start) && text.is_char_boundary(p.end));
    }
}

#[test]
fn no_passage_starts_or_ends_at_a_space() {
    for seed in 1..40 {
        let text = synthetic(seed, 300);
        for (size, overlap) in [(30, 10), (80, 40), (7, 3)] {
            for p in passages(&text, size, overlap) {
                let passage = &text[p];
                assert!(!passage.is_empty());
                assert_eq!(passage, passage.trim(), "seed {seed}");
            }
        }
    }
    let text = "  \n abc def \t ";
    assert_eq!(texts(text, &passages(text, 1_000, 200)), ["abc def"]);
}

#[test]
fn an_empty_text_and_a_text_of_spaces_give_no_passage() {
    assert!(passages("", 1_000, 200).is_empty());
    assert!(passages(" \n\t  \u{3000}", 1_000, 200).is_empty());
}

#[test]
fn an_overlap_above_half_the_size_counts_as_half_the_size() {
    let text = synthetic(7, 500);
    assert_eq!(passages(&text, 40, 39), passages(&text, 40, 20));
    assert_eq!(passages(&text, 40, u64::MAX), passages(&text, 40, 20));
    assert_eq!(passages(&text, 0, 0), passages(&text, 1, 0));
}

#[test]
fn the_same_text_gives_the_same_passages() {
    for seed in 1..20 {
        let text = synthetic(seed, 600);
        let again = text.clone();
        assert_eq!(passages(&text, 1_000, 200), passages(&again, 1_000, 200));
        assert_eq!(passages(&text, 120, 30), passages(&again, 120, 30));
    }
}

#[test]
fn the_cut_of_a_type_of_the_policy_overrides_the_cut_of_the_catalog() {
    let policy = Policy::parse(
        br#"{"models": ["m"], "size": 40, "overlap": 10,
             "types": {"Image": null, "Note": {"size": 15, "overlap": 0}}}"#,
    )
    .unwrap();
    assert_eq!(
        cut_of(&policy, None),
        Some(Cut {
            size: 40,
            overlap: 10
        })
    );
    assert_eq!(
        cut_of(&policy, Some("Page")),
        Some(Cut {
            size: 40,
            overlap: 10
        })
    );
    assert_eq!(
        cut_of(&policy, Some("Note")),
        Some(Cut {
            size: 15,
            overlap: 0
        })
    );
    assert_eq!(cut_of(&policy, Some("Image")), None);

    let text = "one two three four five six seven";
    assert_eq!(
        of_policy(&policy, Some("Page"), text),
        passages(text, 40, 10)
    );
    assert_eq!(
        texts(text, &of_policy(&policy, Some("Note"), text)),
        ["one two three", "four five six", "seven"]
    );
    assert!(of_policy(&policy, Some("Image"), text).is_empty());

    // A policy with no cut of its own takes 1,000 and 200.
    let policy = Policy::parse(br#"{"models": ["m"]}"#).unwrap();
    assert_eq!(
        cut_of(&policy, Some("Page")),
        Some(Cut {
            size: 1_000,
            overlap: 200
        })
    );
}
