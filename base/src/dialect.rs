//! The front's fallback dialect (step 8, PR 3a): GenericDialect, but for the hooks the registry's extensions add (the
//! passes section's `Parse` phase). The front parses a statement with GenericDialect, and parses again with this one only
//! a text that GenericDialect refuses (`parsed::read`). So a text generic reads never meets a hook, and its tree is
//! generic's: the one-parse path (the kept tree is DataFusion's parse) stays exact. Each hook reads only texts generic
//! refuses, and says which (`Parse::reads`, held to it by a test).
//!
//! Every other method is GenericDialect's (`generic!`), and so is its `TypeId`, which sqlparser's `dialect_of!` asks.
//! The corpus test holds the two to one reading of every text generic reads.
use crate::passes::{Hook, Parse};
use datafusion::sql::sqlparser::ast::{Expr, Statement};
use datafusion::sql::sqlparser::dialect::{Dialect, GenericDialect};
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use std::cell::RefCell;

/// The fallback dialect: this build's hooks, and the ones that read something in the text parsed with it.
#[derive(Debug)]
pub(crate) struct Fallback {
    hooks: Vec<(&'static str, Parse)>,
    used: RefCell<Vec<&'static str>>,
}

/// `sql` parsed with the fallback dialect and this build's hooks, and the names of the hooks that read part of it.
pub fn parse(sql: &str) -> (Result<Vec<Statement>, ParserError>, Vec<&'static str>) {
    let d = Fallback { hooks: crate::passes::get().hooks().collect(), used: RefCell::new(vec![]) };
    let mut parsed = Parser::parse_sql(&d, sql);
    let used = d.used.into_inner();
    if let Ok(stmts) = &mut parsed {
        // (an infix hook's form, read as an expression, as generic reads its stored text: `AS MEASURE m`'s alias)
        for (name, h) in &d.hooks {
            if let Hook::Infix { settle, .. } = h.hook {
                if used.contains(name) {
                    stmts.iter_mut().for_each(settle);
                }
            }
        }
    }
    (parsed, used)
}

/// GenericDialect's own answer to each method it answers otherwise than the trait's default (sqlparser 0.62's
/// `impl Dialect for GenericDialect`): those with `&self`, then those with a character. Copied by hand, so a sqlparser
/// with another version fails `the_generic_list_is_sqlparsers_own` until the list is compared with its impl again.
macro_rules! generic {
    ($($f:ident),* ; $($c:ident),*) => {
        $(fn $f(&self) -> bool { GenericDialect {}.$f() })*
        $(fn $c(&self, ch: char) -> bool { GenericDialect {}.$c(ch) })*
    };
}

impl Dialect for Fallback {
    fn dialect(&self) -> std::any::TypeId { std::any::TypeId::of::<GenericDialect>() }

    fn parse_prefix(&self, parser: &mut Parser) -> Option<Result<Expr, ParserError>> {
        for (name, h) in &self.hooks {
            let Hook::Prefix(read) = h.hook else { continue };
            if let Some(read) = read(parser) {
                self.used.borrow_mut().push(name);
                return Some(read);
            }
        }
        None
    }

    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        self.hooks.iter().find_map(|(_, h)| match h.hook {
            Hook::Infix { next, .. } => next(parser).map(Ok),
            _ => None,
        })
    }

    fn parse_infix(&self, parser: &mut Parser, expr: &Expr, _precedence: u8) -> Option<Result<Expr, ParserError>> {
        for (name, h) in &self.hooks {
            let Hook::Infix { read, .. } = h.hook else { continue };
            if let Some(read) = read(parser, expr) {
                self.used.borrow_mut().push(name);
                return Some(read);
            }
        }
        None
    }

    fn parse_statement(&self, parser: &mut Parser) -> Option<Result<Statement, ParserError>> {
        for (name, h) in &self.hooks {
            let Hook::Statement(read) = h.hook else { continue };
            if let Some(read) = read(self, parser) {
                self.used.borrow_mut().push(name);
                return Some(read);
            }
        }
        None
    }

    generic!(
        supports_unicode_string_literal, supports_partition_by_after_order_by, supports_array_join_syntax,
        supports_group_by_expr, supports_group_by_with_modifier, supports_left_associative_joins_without_parens,
        supports_connect_by, supports_match_recognize, supports_pipe_operator, supports_start_transaction_modifier,
        supports_window_function_null_treatment_arg, supports_dictionary_syntax,
        supports_window_clause_named_window_reference, supports_parenthesized_set_variables,
        supports_select_wildcard_except, support_map_literal_syntax, allow_extract_custom, allow_extract_single_quotes,
        supports_extract_comma_syntax, supports_create_view_comment_syntax, supports_parens_around_table_factor,
        supports_values_as_table_factor, supports_create_index_with_clause, supports_explain_with_utility_options,
        supports_limit_comma, supports_update_order_by, supports_from_first_select,
        supports_projection_trailing_commas, supports_asc_desc_in_column_definition, supports_try_convert,
        supports_bitwise_shift_operators, supports_comment_on, supports_load_extension,
        supports_named_fn_args_with_assignment_operator, supports_struct_literal, supports_empty_projections,
        supports_nested_comments, supports_multiline_comment_hints, supports_user_host_grantee,
        supports_string_escape_constant, supports_array_typedef_with_brackets, supports_match_against,
        supports_set_names, supports_comma_separated_set_assignments, supports_filter_during_aggregation,
        supports_select_wildcard_exclude, supports_data_type_signed_suffix, supports_interval_options,
        supports_quote_delimited_string, supports_select_wildcard_replace, supports_select_wildcard_ilike,
        supports_select_wildcard_rename, supports_optimize_table, supports_install, supports_detach, supports_prewhere,
        supports_with_fill, supports_limit_by, supports_interpolate, supports_settings, supports_select_format,
        supports_comment_optimizer_hint, supports_constraint_keyword_without_name, supports_key_column_option,
        supports_comma_separated_trim, supports_cte_without_as, supports_select_item_multi_column_alias,
        supports_xml_expressions
        ;
        is_delimited_identifier_start, is_identifier_start, is_identifier_part
    );
}

#[cfg(test)]
mod tests {
    /// `generic!` copies the methods sqlparser 0.62.0's GenericDialect answers itself: a new override in another version
    /// would fall back to the trait's default here without a word. So this build's sqlparser must be the one the list was
    /// compared with; on an upgrade, compare `impl Dialect for GenericDialect` with the list, then change the version here.
    #[test]
    fn the_generic_list_is_sqlparsers_own() {
        let lock = include_str!("../../Cargo.lock");
        let version = lock.split("[[package]]").find_map(|p| p.contains("\nname = \"sqlparser\"\n").then(|| p.lines().find_map(|l| l.strip_prefix("version = "))).flatten());
        assert_eq!(version, Some("\"0.62.0\""), "a sqlparser of another version: compare GenericDialect's methods with `generic!`");
    }

}
