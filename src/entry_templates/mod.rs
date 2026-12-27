//! Entry templates: one file and one register line per entry, from a copy. This folder holds a template for each kind of
//! entry that has a list of its own: `function.rs` (a scalar function), `file_format.rs` (a table's data files' format) and
//! `statement.rs` (a statement). Each is real code, compiled in the root's unit tests only (`#[cfg(test)] mod
//! entry_templates;` in lib.rs), so it can't rot: `built_tests.rs` builds a registry with these templates and reads each
//! one back from its list. To add an entry, copy `<kind>.rs` to `src/<name>.rs` (a function: beside the set it joins),
//! rename what it names `template`, add its `mod` line in src/lib.rs and its one register line where the comment at its
//! top says. Its `pondra.*` list, its docs page's generated table and the agent guide then have it, with no other edit
//! (`python3 tools/docs_check.py --write-tables` writes the pages).

use crate::registry::BuiltIn;

pub mod file_format;
pub mod function;
#[cfg(feature = "lake")]
pub mod statement;

/// The file format's register line, in every unit test's build (`lib.rs`, `built_in`): a table there may be of a format that numbers no
/// rows, as Vortex's doesn't.
pub static FORMAT: BuiltIn = BuiltIn { name: "entry_templates_format", requires: &[], register: |r| r.section_mut::<crate::file_formats::FileFormats>().add(&file_format::TEMPLATE) };

/// The templates' extension: its other register lines, as their owning extensions hold them, one each.
pub static TEMPLATES: BuiltIn = BuiltIn {
    name: "entry_templates",
    #[cfg(feature = "lake")]
    requires: &["catalog"],
    #[cfg(not(feature = "lake"))]
    requires: &[],
    register: |r| {
        r.section_mut::<crate::engine::Functions>().add("entry_templates", |ctx| {
            function::register(&ctx);
            ctx
        });
        #[cfg(feature = "lake")]
        r.section_mut::<crate::statements::Statements>().add(&statement::TEMPLATE);
    },
};
