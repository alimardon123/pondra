//! `keyed`: the extension the host's tests load for secrets (`pondra:secret`, step 15-4), written with the kit. It reads the
//! lake's secret `maps_key`, which its INSTALL lends it: `key_field(field)` is one of its fields, NULL when it has none;
//! `lent(name)` names a secret's fields, or says why the extension can't read it (not lent, or gone).
//!
//! ```sql
//! CREATE SECRET maps_key (TYPE generic, token 'abc');
//! INSTALL keyed FROM 'keyed-0.1.wasm' WITH (secrets = 'maps_key');
//! SELECT key_field('token'), lent('maps_key'), lent('other');  -- 'abc', 'token, type', 'keyed isn't lent the secret other: …'
//! ```
use pondra_extension::{secret, Extension};

fn keyed() -> Extension {
    Extension::new("keyed", "0.1")
        .secret("maps_key")
        .scalar("key_field", |field: String| -> Result<Option<String>, String> {
            Ok(secret("maps_key")?.into_iter().find(|(k, _)| *k == field).map(|(_, v)| v))
        })
        .scalar("lent", |name: String| match secret(&name) {
            Ok(fields) => fields.into_iter().map(|(k, _)| k).collect::<Vec<_>>().join(", "),
            Err(e) => e,
        })
}

pondra_extension::export!(keyed);
