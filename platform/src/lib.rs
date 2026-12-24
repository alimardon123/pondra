//! Pondra's platform floor: implementations of base's traits that only hosts reach (the native machine's store, network,
//! crypto, TLS and memory). Cut as its own crate at step 16 (`designs/redesign/redesign.md` §4); the floors lint is `tools/layers.py`.

// On a page, `tokio` is the stand-in in `web/tokio`, under its own name in Cargo.toml: this makes it `tokio` for every
// module, as the native build's dependency is.
#[cfg(target_arch = "wasm32")]
extern crate pondra_tokio_web as tokio;

// The base modules these files name, as `crate::<module>` paths resolve here: one line per gate, since a brace group
// can't carry a cfg per item.
#[cfg(feature = "lake")] use pondra_base::{byte_range, calls, clock, env, fetch, net, node_state, store_wire, text};
#[cfg(all(feature = "lake", not(target_arch = "wasm32")))] use pondra_base::cipher;
#[cfg(all(feature = "lake", any(target_arch = "wasm32", test)))] use pondra_base::codes;
#[cfg(feature = "doors")] use pondra_base::{buckets, machine, spawns};

// The platform's modules, each with the floor's gate it is built under.
#[cfg(feature = "lake")] pub mod budget;
#[cfg(feature = "lake")] pub mod crypto;
#[cfg(feature = "lake")] pub mod dial;
#[cfg(feature = "doors")] pub mod folders; // (a machine's folders: a lake's and a lake in memory's spill folder, the hosts install them)
#[cfg(all(feature = "doors", target_os = "linux", target_env = "gnu"))] pub mod jemalloc;
#[cfg(feature = "lake")] pub mod joined; // (a page's store for the lake it joined: its node's `/store`, read with the page's sign-in)
#[cfg(feature = "doors")] pub mod os; // (the native machine: the program's and a library's process install it)
#[cfg(feature = "doors")] pub mod served_store;
#[cfg(feature = "doors")] pub mod tls;

/// Platform's own unit tests link no program: their extensions are base's settings and the platform's dial, and the
/// calls' stand-in for the release and format headers (the root's `format::headers`).
#[cfg(all(test, feature = "lake"))]
mod built_in {
    use pondra_base::registry::{BuiltIn, Built};

    #[unsafe(no_mangle)]
    fn pondra_built_in() -> &'static Built {
        // (a static: a reference to a static isn't promoted out of a function's body)
        static BUILT: Built = Built {
            extensions: &[&pondra_base::settings::SETTINGS, &DIALS],
            unit_tests: true,
        };
        &BUILT
    }

    /// A test's fixed headers, as the root's `format::headers` gives them.
    fn who(_release: &str) -> [(&'static str, String); 2] {
        [("x-pondra-version", "test".into()), ("x-pondra-format", "20".into())]
    }

    /// The node's dial section, as the hosts fill it, for the platform's tests: the native dial and fixed headers; and jemalloc's pools.
    static DIALS: BuiltIn = BuiltIn {
        name: "platform_tests",
        requires: &[],
        register: |r| {
            let dials = r.section_mut::<pondra_base::calls::Dials>();
            dials.native = Some(crate::dial::native);
            dials.who = Some(who);
            #[cfg(all(feature = "doors", target_os = "linux", target_env = "gnu"))]
            {
                r.section_mut::<pondra_base::machine::Allocator>().pool = Some(crate::jemalloc::pool);
            }
        },
    };
}
