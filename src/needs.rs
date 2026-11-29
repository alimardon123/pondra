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
    /// What it is, the form that lacks it (a node, or a page: the core names no target, §9), and what to do without it.
    fn words(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Need::Listening => ("a port to listen on", "this node", "a node started with pondra serve has one"),
            Need::Network => ("the network", "this node", "it reaches no other machine"),
            Need::Python => ("Python", "this node", "it was started without --python (start it with --python <python>, or --python auto)"),
            Need::Processes => ("a process to run in", "a page", "a browser starts no processes; a node runs it in one of its own"),
            Need::Sockets => ("a socket", "a page", "a browser opens no sockets; a node opens them"),
            Need::Disk => ("a disk", "a page", "its lake is in memory or in a bucket"),
        }
    }
}

/// The refusal of `what` where this form lacks `need`, in the one shape every form's refusal has.
pub fn lacking(what: &str, need: Need) -> anyhow::Error {
    let (thing, form, instead) = need.words();
    crate::codes::coded("0A000", format!("{what} needs {thing}, which {form} doesn't have: {instead}"))
}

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
            let (thing, form, instead) = need.words();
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

    /// A node has processes, sockets, a disk and the network; a port to listen on is its own once it serves.
    #[test]
    fn a_node_offers_what_it_has() {
        assert!(offered(Need::Processes) && offered(Need::Sockets) && offered(Need::Disk) && offered(Need::Network));
        assert!(!offered(Need::Listening));
    }
}
