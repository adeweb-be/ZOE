//! The text of the streams of a command.

use std::process::Output;

/// Return the text of the bytes of a stream.
pub fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// Return the text of the stdout of `output`.
pub fn stdout(output: &Output) -> String {
    text(&output.stdout)
}

/// Return the text of the stderr of `output`.
pub fn stderr(output: &Output) -> String {
    text(&output.stderr)
}

/// Return the text of the stdout and of the stderr of `output`.
pub fn texts(output: &Output) -> (String, String) {
    (stdout(output), stderr(output))
}

/// Return the text of both streams of `output`, stdout first, as one text.
pub fn streams(output: &Output) -> String {
    stdout(output) + &stderr(output)
}

/// Return the line of `report` that starts with `head`, after its spaces.
pub fn line<'a>(report: &'a str, head: &str) -> &'a str {
    report
        .lines()
        .map(str::trim_start)
        .find(|line| line.starts_with(head))
        .unwrap_or_else(|| panic!("no line {head:?} in {report}"))
}

/// Assert that no stream of `output` holds a word of `words`.
pub fn assert_holds_none(output: &Output, words: &[&str]) {
    let all = streams(output);
    for word in words {
        assert!(!all.contains(word), "a word of a text in:\n{all}");
    }
}
