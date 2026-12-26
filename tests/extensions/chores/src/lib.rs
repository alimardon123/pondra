//! `chores`: an extension with two jobs. `sweep` counts the rows of `notes` into `swept` every hour, with the role it runs as (`who`);
//! `idle` does nothing.
use pondra_extension::Extension;

fn chores() -> Extension {
    Extension::new("chores", "0.1")
        .job("sweep", "1 hour", "count the notes into swept", || Ok(vec!["INSERT INTO swept SELECT count(*) AS n, current_user AS who FROM notes".to_string()]))
        .job("idle", "1 day", "nothing to do", || Ok(vec![]))
}

pondra_extension::export_with_jobs!(chores);
