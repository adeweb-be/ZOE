//! The person who runs `zoe admin promote` on a server of a pair.
//!
//! The person looks at the other server first. When it is down, and the
//! link is good, the person gives `--leader-is-stopped`. So the word is right
//! at the moment of the command. The other server can start just after it,
//! and then it answers. A wrong word can give two leaders in one term (ADR
//! 0075, known limits), so no run has one (`World::has_word`).
//!
//! The person knows which server led last. A server that never followed the
//! last term does not get the word: its new term could be that term again.

use std::sync::Arc;
use std::time::Duration;

use super::super::net;
use super::super::rng::Rng;
use super::super::world::{Shared, sleep};
use super::{NODES, name};
use crate::replication::Promotions;

/// The most times that a person runs the command.
const TRIES: usize = 6;

/// The pauses between two commands. A server that starts at the same moment
/// has its role after the shortest one or before the longest one.
const PAUSE: (Duration, Duration) = (Duration::from_millis(300), Duration::from_secs(4));

/// A person who promotes the server `node`.
pub(super) struct Person {
    pub(super) shared: Arc<Shared>,
    pub(super) rng: Rng,
    pub(super) node: usize,
}

impl Person {
    /// Run the command until the server leads, or until the tries end.
    pub(super) async fn run(mut self) {
        for _ in 0..TRIES {
            if self.promotes().await {
                break;
            }
            let pause = self.rng.between(PAUSE.0, PAUSE.1);
            sleep(&self.shared, pause).await;
        }
        let mut state = self.shared.lock();
        state.pair.persons -= 1;
        state.pair.running -= 1;
    }

    /// Look at the servers. Return the way to promote the server, and if the
    /// other one is down, or `None` when the server itself is down.
    fn looks(&self) -> Option<(Promotions, bool)> {
        let mut state = self.shared.lock();
        let last = state.pair.last_term();
        let down = state.pair.nodes[(self.node + 1) % NODES]
            .generation
            .is_none();
        let cut = (0..NODES).any(|node| state.partitioned(net::link(node)).is_some());
        let good = !cut && state.pair.link_delay.is_none();
        let server = &mut state.pair.nodes[self.node];
        let promotions = server.promotions.clone()?;
        let word = down && good && server.followed >= last;
        if word {
            server.words += 1;
        }
        let how = if word {
            ", because its leader is stopped"
        } else {
            ""
        };
        state.trace(format!("a person promotes {}{how}", name(self.node)));
        Some((promotions, word))
    }

    /// Run the command once. Return true when the server leads.
    async fn promotes(&self) -> bool {
        let Some((promotions, word)) = self.looks() else {
            return false;
        };
        let done = promotions.promote(word).await;
        let mut state = self.shared.lock();
        let name = name(self.node);
        match done {
            Ok(promoted) => {
                state.trace(format!("{name} is promoted: {promoted:?}"));
                state.pair.count(if word {
                    "a promotion with a stopped leader"
                } else {
                    "a promotion"
                });
                // The promotion can end a pack of the standby in its middle.
                state.pair.cut_pack = true;
                true
            }
            Err(refused) => {
                let (code, text) = (refused.code, refused.text);
                state.trace(format!("{name} is not promoted: {code}: {text}"));
                state.pair.count("a refused promotion");
                match code {
                    "leader_stays" if text.contains("pack") => {
                        state
                            .pair
                            .count("a promotion refused in a pack of the leader");
                    }
                    "not_packed" => {
                        state
                            .pair
                            .count("a promotion refused in a pack of the standby");
                    }
                    _ => {}
                }
                // A server that stops can have the new term on its disk, and
                // one that leads can open its port just after this.
                let server = &mut state.pair.nodes[self.node];
                if word && code != "stopping" && server.lead.is_none() {
                    server.words = server.words.saturating_sub(1);
                }
                code == "leads"
            }
        }
    }
}
