//! What a statement or a call needs that a form may lack, and the one refusal when it lacks it (step 12, PR 4):
//! `{what} needs {thing}, which {form} doesn't have: {instead}` (0A000). Each need's words are here once. Where it is
//! checked stays where the fact is known: a statement entry's `needs` before its handler runs (`statements`), and a
//! call that fails deep in its handler (a page's Python, its Kafka cluster, its folder) where it fails.

use std::sync::atomic::{AtomicBool, Ordering};

/// Something a form offers or lacks (docs/forms.json's forms), from the facts a node has today; step 2's lifecycle facts
/// take this over.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Need {
    /// A port it listens on: a node that serves (`pondra serve`), not one in a program's process or a page.
    Listening,
    /// The network: every form reaches it.
    Network,
    /// Python to run a routine in: a node started with `--python`.
    Python,
    /// A process of its own to run in (Python, a lake's leader): a browser starts none.
    Processes,
    /// A socket (a Kafka cluster's): a browser opens none.
    Sockets,
    /// A disk, for a lake in a folder: a page's lake is in memory or in a bucket.
    Disk,
}

/// Started with Python (`python::init`): the one fact of what this process offers that it learns as it starts.
static PYTHON: AtomicBool = AtomicBool::new(false);

impl Need {
    /// Every need, in its order: `named` finds one by its word.
    const ALL: [Need; 6] = [Need::Listening, Need::Network, Need::Python, Need::Processes, Need::Sockets, Need::Disk];

    /// Its word: a statement's `needs` as `pondra.statements` shows them, and a member's offers on its beat.
    pub fn word(self) -> &'static str {
        match self {
            Need::Listening => "listening",
            Need::Network => "network",
            Need::Python => "python",
            Need::Processes => "processes",
            Need::Sockets => "sockets",
            Need::Disk => "disk",
        }
    }

    /// The need a word names; None for one a newer member says, which this one doesn't know (skipped).
    pub fn named(word: &str) -> Option<Need> { Need::ALL.into_iter().find(|n| n.word() == word) }

    /// What it is, the form that lacks it (a node, or a page: the core names no target, §9), what to do without it, and, for a
    /// fact a member reports (`reported`), how to start one that has it (`lacking_on_every`).
    fn words(self) -> (&'static str, &'static str, &'static str, Option<&'static str>) {
        match self {
            Need::Listening => ("a port to listen on", "this node", "a node started with pondra serve has one", None),
            Need::Network => ("the network", "this node", "it reaches no other machine", None),
            Need::Python => ("Python", "this node", "it was started without --python (start it with --python <python>, or --python auto)", Some("--python <python>, or --python auto")),
            Need::Processes => ("a process to run in", "a page", "a browser starts no processes; a node runs it in one of its own", None),
            Need::Sockets => ("a socket", "a page", "a browser opens no sockets; a node opens them", None),
            Need::Disk => ("a disk", "a page", "its lake is in memory or in a bucket", None),
        }
    }
}

/// The refusal of `what` where this form lacks `need`, in the one shape every form's refusal has.
pub fn lacking(what: &str, need: Need) -> anyhow::Error {
    let (thing, form, instead, _) = need.words();
    crate::codes::coded("0A000", format!("{what} needs {thing}, which {form} doesn't have: {instead}"))
}

/// The refusal of `what` where no live member of the lake offers `need` (a statement's spread, `spmd::Over::of`): the same
/// shape, and how to start one that has it.
pub fn lacking_on_every(what: &str, need: Need) -> anyhow::Error {
    let (thing, _, instead, start) = need.words();
    let instead = start.map_or_else(|| instead.to_string(), |s| format!("start one with it ({s})")); // (a form's fact is alike on every member: never asked so)
    crate::codes::coded("0A000", format!("{what} needs {thing}, which none of this lake's live members has: {instead}"))
}

/// The facts that may differ between one cluster's members, as this process offers them (its beat says them, and the
/// leader keeps them). A form's facts (a port, the network, processes, sockets, a disk) are alike on one cluster's
/// members, so they aren't reported; the next is a GPU (G2, after 1.0), with its first user.
pub fn reported() -> Vec<Need> { [Need::Python].into_iter().filter(|n| offered(*n)).collect() }

/// Whether this process offers `need`, by what it was started with. A port to listen on is a node's own once it serves
/// (`statements`, from `NodeState::serving`), so it isn't offered here. A page lacks processes, sockets and a disk, and
/// each of its calls that would use one says so where it fails, in these words; until step 2's platform facts say
/// what a page offers, this check takes them as offered.
pub fn offered(need: Need) -> bool {
    match need {
        Need::Listening => false,
        Need::Python => PYTHON.load(Ordering::Relaxed),
        Need::Network | Need::Processes | Need::Sockets | Need::Disk => true,
    }
}

/// This process runs Python (`--python`), or not: set once as it starts (`python::init`).
pub fn offer_python(runs: bool) {
    PYTHON.store(runs, Ordering::Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every refusal has the one shape, its SQLSTATE 0A000, and names this form.
    #[test]
    fn a_lacking_need_is_refused_in_one_shape() {
        for need in [Need::Listening, Need::Network, Need::Python, Need::Processes, Need::Sockets, Need::Disk] {
            let e = lacking("SERVE THING", need);
            let (thing, form, instead, _) = need.words();
            assert_eq!(e.to_string(), format!("SERVE THING needs {thing}, which {form} doesn't have: {instead}"));
            assert_eq!(crate::codes::of(&e), "0A000", "{need:?}");
        }
        assert_eq!(
            lacking("the Python function f", Need::Python).to_string(),
            "the Python function f needs Python, which this node doesn't have: it was started without --python (start it with --python <python>, or --python auto)"
        );
        assert_eq!(
            lacking("Python", Need::Processes).to_string(),
            "Python needs a process to run in, which a page doesn't have: a browser starts no processes; a node runs it in one of its own"
        );
    }

    /// Each word names its need back, and an unknown word names none (a newer member's fact).
    #[test]
    fn a_word_names_its_need() {
        for need in Need::ALL {
            assert_eq!(Need::named(need.word()), Some(need));
        }
        assert_eq!(Need::named("gpu"), None);
    }

    /// A refusal where no live member offers the need: the same shape, and how to start one that has it.
    #[test]
    fn a_need_no_member_offers_is_refused_in_one_shape() {
        let e = lacking_on_every("the Python function f", Need::Python);
        assert_eq!(e.to_string(), "the Python function f needs Python, which none of this lake's live members has: start one with it (--python <python>, or --python auto)");
        assert_eq!(crate::codes::of(&e), "0A000");
    }

    /// A node has processes, sockets, a disk and the network; a port to listen on is its own once it serves.
    #[test]
    fn a_node_offers_what_it_has() {
        assert!(offered(Need::Processes) && offered(Need::Sockets) && offered(Need::Disk) && offered(Need::Network));
        assert!(!offered(Need::Listening));
    }
}
