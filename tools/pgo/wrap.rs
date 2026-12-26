//! cargo's RUSTC_WRAPPER for both builds of ADR-133: a crate's functions are named for its package and version alone.
//!
//! A profile's counts are kept by a function's name, and every name holds a hash of what Cargo says of its crate
//! (`-C metadata`): the target, the profile, LTO and Cargo's own ways with them, so that no two builds agree. Two
//! versions of a package do differ, which is all a program needs. (In Rust, not in bash: Windows starts no script here.)
use std::process::{exit, Command};
use std::{env, ffi::OsString};

fn main() {
    let of = |key: &str| env::var(key).unwrap_or_default();
    let name: OsString = format!("metadata={}-{}", of("CARGO_PKG_NAME"), of("CARGO_PKG_VERSION")).into();
    let mut args = env::args_os().skip(1);
    let rustc = args.next().expect("wrap RUSTC ARGS…");
    let args = args.map(|a| if a.to_string_lossy().starts_with("metadata=") { name.clone() } else { a });
    let ended = Command::new(&rustc).args(args).status().unwrap_or_else(|e| panic!("{rustc:?}: {e}"));
    exit(ended.code().unwrap_or(1))
}
