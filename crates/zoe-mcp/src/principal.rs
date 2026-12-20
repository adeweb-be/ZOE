//! The principal of the content tools (ADR 0074, section 1).
//!
//! A principal is a set of tokens of `allowedRolesAndUsers`, as
//! `_listAllowedRolesAndUsers` of CMFPlone gives them for a user, and two
//! flags: it sees inactive content, or not; it reads tids before the last
//! published tid, or not. The operator writes the tokens. The server reads
//! no user and no group of a site.

use std::collections::BTreeSet;

/// The most bytes of a token.
pub const TOKEN_BYTES: usize = 256;

/// The principal of the content tools of a session: its tokens, sorted and
/// each once, and its two flags.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Principal {
    tokens: Vec<String>,
    inactive: bool,
    history: bool,
}

impl Principal {
    /// The anonymous user of Plone: the token `Anonymous`, and neither
    /// flag. The content tools of the ops role run as this principal.
    pub fn anonymous() -> Self {
        Self {
            tokens: vec!["Anonymous".to_owned()],
            inactive: false,
            history: false,
        }
    }

    /// Return the principal of the tokens of `text`, separated by commas.
    /// The spaces around a token do not count. With `inactive`, it sees
    /// inactive content. With `history`, it reads older tids.
    ///
    /// Fail on an empty list, on an empty token, on a token of more than
    /// 256 bytes and on a token with a control character.
    pub fn parse(text: &str, inactive: bool, history: bool) -> Result<Self, String> {
        if text.trim().is_empty() {
            return Err("a principal has one token at least".to_owned());
        }
        let mut tokens = BTreeSet::new();
        for token in text.split(',').map(str::trim) {
            if token.is_empty() {
                return Err("a principal has no empty token".to_owned());
            }
            if token.len() > TOKEN_BYTES {
                return Err(format!(
                    "a token of a principal holds at most {TOKEN_BYTES} bytes"
                ));
            }
            if token.chars().any(char::is_control) {
                return Err("a token of a principal holds no control character".to_owned());
            }
            tokens.insert(token.to_owned());
        }
        Ok(Self {
            tokens: tokens.into_iter().collect(),
            inactive,
            history,
        })
    }

    /// The tokens, sorted, each once.
    pub fn tokens(&self) -> &[String] {
        &self.tokens
    }

    /// Tell if the principal sees inactive content.
    pub fn sees_inactive(&self) -> bool {
        self.inactive
    }

    /// Tell if the principal reads tids before the last published tid.
    pub fn reads_history(&self) -> bool {
        self.history
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_principal_keeps_its_tokens_sorted_and_once() {
        let p = Principal::parse("user:a, Member,Anonymous,Member", false, false).unwrap();
        assert_eq!(p.tokens(), ["Anonymous", "Member", "user:a"]);
        assert!(!p.sees_inactive());
        assert!(!p.reads_history());
        let p = Principal::parse("Anonymous", true, true).unwrap();
        assert!(p.sees_inactive());
        assert!(p.reads_history());
    }

    #[test]
    fn a_bad_list_of_tokens_is_refused() {
        for text in ["", " ", "a,,b", "a,", "a\nb", &"x".repeat(TOKEN_BYTES + 1)] {
            assert!(Principal::parse(text, false, false).is_err(), "{text:?}");
        }
        assert!(Principal::parse(&"x".repeat(TOKEN_BYTES), false, false).is_ok());
    }

    #[test]
    fn anonymous_has_one_token_and_no_flag() {
        let p = Principal::anonymous();
        assert_eq!(p.tokens(), ["Anonymous"]);
        assert!(!p.sees_inactive());
        assert!(!p.reads_history());
        assert_eq!(p, Principal::parse("Anonymous", false, false).unwrap());
    }
}
