//! The limit of the open files of the process, which `zoe serve` raises at
//! its start.
//!
//! Each connection, each segment of a log and each open blob takes a file
//! descriptor. Many systems give a process a soft limit of 1,024 and a much
//! higher hard limit, up to which a process can raise the soft one. A
//! library must not change a limit of its process, so the command calls
//! this and `Server::start` does not.

use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

/// The highest soft limit that `setrlimit` of the system takes, or `None`
/// for no bound of its own. macOS documents `OPEN_MAX` as the bound, also
/// under a hard limit without an end.
const HIGHEST: Option<u64> = if cfg!(target_os = "macos") {
    Some(10_240)
} else {
    None
};

/// Raise the soft limit of the open files to the hard limit, and log the
/// limit. A raise that fails logs a warning, and the server starts with the
/// limit that it has.
pub(super) fn raise_limit() {
    let limits = getrlimit(Resource::Nofile);
    let Some(wanted) = raised(limits, HIGHEST) else {
        tracing::info!(limit = %text(limits.current), "the limit of open files");
        return;
    };
    let new = Rlimit {
        current: wanted,
        maximum: limits.maximum,
    };
    match setrlimit(Resource::Nofile, new) {
        Ok(()) => tracing::info!(
            limit = %text(wanted),
            before = %text(limits.current),
            "the limit of open files: raised"
        ),
        Err(error) => tracing::warn!(
            limit = %text(limits.current),
            wanted = %text(wanted),
            "cannot raise the limit of open files: {error}"
        ),
    }
}

/// Return the soft limit to set in the place of the one of `limits`, or
/// `None` when it is high enough. `highest` bounds it. A limit of `None`
/// has no end.
fn raised(limits: Rlimit, highest: Option<u64>) -> Option<Option<u64>> {
    let current = limits.current?;
    let wanted = match (limits.maximum, highest) {
        (Some(hard), Some(highest)) => Some(hard.min(highest)),
        (hard, highest) => hard.or(highest),
    };
    wanted
        .is_none_or(|wanted| wanted > current)
        .then_some(wanted)
}

/// Return the text of a limit.
fn text(limit: Option<u64>) -> String {
    limit.map_or_else(|| "unlimited".to_owned(), |limit| limit.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits(current: Option<u64>, maximum: Option<u64>) -> Rlimit {
        Rlimit { current, maximum }
    }

    #[test]
    fn the_soft_limit_goes_up_to_the_hard_limit() {
        let raised = |current, maximum| raised(limits(current, maximum), None);
        assert_eq!(raised(Some(1024), Some(65_536)), Some(Some(65_536)));
        assert_eq!(raised(Some(1024), None), Some(None));
        // It is there already.
        assert_eq!(raised(Some(1024), Some(1024)), None);
        assert_eq!(raised(None, None), None);
    }

    #[test]
    fn the_bound_of_the_system_wins_over_a_higher_hard_limit() {
        let raised = |current, maximum| raised(limits(current, maximum), Some(10_240));
        assert_eq!(raised(Some(256), None), Some(Some(10_240)));
        assert_eq!(raised(Some(256), Some(65_536)), Some(Some(10_240)));
        assert_eq!(raised(Some(256), Some(4096)), Some(Some(4096)));
        // A soft limit above the bound never goes down.
        assert_eq!(raised(Some(20_000), None), None);
    }
}
