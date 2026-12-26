//! `leans`: the extension the host's tests load for requirements (P2, `requires`), written with the kit. It needs `words`
//! at 0.1 (a range: `>=0.1.0, <0.2.0`), so INSTALL refuses it until words is there, and UNINSTALL words refuses while it is.
//!
//! ```sql
//! SELECT twice(21);                             -- 42
//! ```
use pondra_extension::Extension;

fn leans() -> Extension {
    Extension::new("leans", "0.1")
        .requires("words", "0.1")
        .scalar("twice", |n: i64| n * 2)
}

pondra_extension::export!(leans);
