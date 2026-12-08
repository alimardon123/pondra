//! `widgets`: an extension that adds a kind of object and the statements that keep it (step 15-5). `CREATE WIDGET name SIZE
//! n [COLOR c]` keeps a widget (the host checks its definition against the kind's schema), `DROP WIDGET name` drops one, and
//! `LOG WIDGET name` answers with SQL the host runs as its caller: a table `widget_log` made if it isn't there, and a row.
//! `PEEK WIDGETS query` asks the query as its caller (`pondra:request`) and answers one row, the Arrow IPC bytes it was
//! given in hex, so a test reads back exactly what the extension saw.
wit_bindgen::generate!({ path: "../../../wit", world: "extension-with-statements", generate_all });

struct Widgets;

const DESCRIBE: &str = r#"{"name": "widgets", "version": "0.1", "functions": [],
 "kinds": [{"name": "widget", "about": "a widget of a size and a color",
            "schema": {"type": "object", "required": ["size"],
                       "properties": {"size": {"type": "integer"}, "color": {"type": "string", "enum": ["red", "green", "blue"]}}}}],
 "statements": [{"words": ["CREATE", "WIDGET"], "about": "keeps a widget"},
                {"words": ["DROP", "WIDGET"], "about": "drops a widget"},
                {"words": ["LOG", "WIDGET"], "about": "writes a widget's name to widget_log, as its caller"},
                {"words": ["PEEK", "WIDGETS"], "about": "asks a query as its caller, and answers the rows it was given"}]}"#;

impl Guest for Widgets {
    fn describe() -> String {
        DESCRIBE.to_string()
    }

    fn call(name: String, _batch: Vec<u8>) -> Result<Vec<u8>, String> {
        Err(format!("widgets has no function {name}"))
    }

    fn statement(words: String, text: String) -> Result<String, String> {
        let said: Vec<&str> = text.trim().trim_end_matches(';').split_whitespace().collect();
        let after = |n: usize| match said.get(n).map(|w| w.to_lowercase()) {
            Some(w) if w.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') => Ok(w),
            Some(w) => Err(format!("{w}: a widget's name is letters, digits and _")),
            None => Err(format!("{words} name: a widget's name is missing")),
        };
        match words.as_str() {
            "CREATE WIDGET" => {
                let name = after(2)?;
                let mut definition = Vec::new();
                let mut rest = said[3..].iter();
                while let Some(w) = rest.next() {
                    let value = rest.next().ok_or_else(|| format!("{w} takes a value"))?;
                    match w.to_uppercase().as_str() {
                        "SIZE" => definition.push(format!("\"size\": {}", value.parse::<i64>().map(|n| n.to_string()).unwrap_or_else(|_| format!("{value:?}")))),
                        "COLOR" => definition.push(format!("\"color\": {:?}", value.trim_matches('\'').to_lowercase())),
                        other => return Err(format!("CREATE WIDGET takes SIZE and COLOR, not {other}")),
                    }
                }
                Ok(format!(r#"{{"put": {{"kind": "widget", "name": "{name}", "definition": {{{}}}}}}}"#, definition.join(", ")))
            }
            "DROP WIDGET" => Ok(format!(r#"{{"drop": {{"kind": "widget", "name": "{}"}}}}"#, after(2)?)),
            "LOG WIDGET" => {
                let name = after(2)?;
                Ok(format!(r#"{{"sql": ["CREATE TABLE IF NOT EXISTS widget_log (name TEXT)", "INSERT INTO widget_log VALUES ('{name}')"]}}"#))
            }
            "PEEK WIDGETS" => {
                let query = text.trim().trim_end_matches(';').splitn(3, char::is_whitespace).nth(2).unwrap_or_default();
                let rows = pondra::request::request::query(query)?;
                let hex: String = rows.iter().map(|b| format!("{b:02x}")).collect();
                Ok(format!(r#"{{"sql": ["SELECT '{hex}' AS ipc"]}}"#))
            }
            _ => Err(format!("widgets has no statement {words}")),
        }
    }
}

export!(Widgets);
