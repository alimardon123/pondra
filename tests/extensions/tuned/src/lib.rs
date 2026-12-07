//! `tuned`: the extension the host's tests load for settings (`pondra:settings`, step 15-4), written with the kit. A session
//! sets its settings as `SET tuned.greeting = 'hi'`; `greet(name)` says the greeting `times` times and then the name,
//! upper-cased when `loud`; `told(key)` is a setting as the call reads it, NULL when it has none.
//!
//! ```sql
//! SELECT greet('Ada');                          -- 'hello Ada'
//! SET tuned.greeting = 'hi'; SET tuned.times = 2;
//! SELECT greet('Ada'), told('ratio');           -- 'hi hi Ada', NULL (no default)
//! ```
use pondra_extension::{setting, Extension};

fn tuned() -> Extension {
    Extension::new("tuned", "0.1")
        .setting("greeting", "text", Some("hello"), "what greet says first")
        .setting("times", "int", Some("1"), "how many times greet says it")
        .setting("loud", "bool", Some("false"), "whether greet shouts")
        .setting("ratio", "float", None, "none until a session sets it")
        .scalar("greet", |name: String| {
            let greeting = setting("greeting").unwrap_or_default();
            let times: usize = setting("times").and_then(|t| t.parse().ok()).unwrap_or(1);
            let said = format!("{}{name}", format!("{greeting} ").repeat(times));
            match setting("loud").as_deref() {
                Some("true") => said.to_uppercase(),
                _ => said,
            }
        })
        .scalar("told", |key: String| setting(&key))
}

pondra_extension::export!(tuned);
