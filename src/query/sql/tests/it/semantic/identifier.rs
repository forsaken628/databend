// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::io::Write;

use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FormatOptions;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::SelectTarget;
use databend_common_ast::ast::SetExpr;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TableReference;
use databend_common_ast::ast::format_sql;
use databend_common_ast::ast::quote::display_ident;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_sql;
use databend_common_ast::parser::token::is_reserved_keyword;
use databend_common_ast::parser::tokenize_sql;
use databend_common_exception::Result;
use databend_common_sql::NameResolutionContext;
use databend_common_sql::variable_value_identifier;

use crate::framework::golden::open_golden_file;
use crate::framework::golden::write_case_title;

fn write_normalized_identifier(
    file: &mut impl Write,
    label: &str,
    ident: &Identifier,
    context: &NameResolutionContext,
) -> Result<()> {
    let normalized = context.normalize_identifier(ident);
    let quote = normalized.quote.unwrap_or('-');
    writeln!(file, "{label}: name={} quote={quote}", normalized.name)?;
    Ok(())
}

fn write_context(file: &mut impl Write, context: &NameResolutionContext) -> Result<()> {
    writeln!(
        file,
        "context: unquoted_case_sensitive={} quoted_case_sensitive={} deny_column_reference={}",
        context.unquoted_ident_case_sensitive,
        context.quoted_ident_case_sensitive,
        context.deny_column_reference
    )?;
    Ok(())
}

#[test]
fn test_identifier_semantics() -> Result<()> {
    let mut file = open_golden_file("semantic", "identifier.txt")?;

    write_case_title(
        &mut file,
        "quoted_cte_round_trip_preserves_quotes",
        "AST round-tripping should keep quoted identifiers in the rendered SQL.",
    )?;
    let sql = r#"WITH "QuotedCTE" AS (SELECT id, "Value" FROM "QuotedTable" WHERE id = 1) SELECT * FROM "QuotedCTE""#;
    let tokens = tokenize_sql(sql)?;
    let (stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL)?;
    writeln!(file, "input_sql: {sql}")?;
    writeln!(file, "round_trip_sql: {stmt}")?;
    writeln!(file)?;

    write_case_title(
        &mut file,
        "normalization_keeps_quote_information",
        "Identifier normalization may fold case, but it must preserve whether the identifier was quoted.",
    )?;
    let case_insensitive_context = NameResolutionContext {
        unquoted_ident_case_sensitive: false,
        quoted_ident_case_sensitive: false,
        deny_column_reference: false,
    };
    write_context(&mut file, &case_insensitive_context)?;
    let quoted_ident = Identifier {
        span: Default::default(),
        name: "MixedCase".to_string(),
        quote: Some('"'),
        ident_type: Default::default(),
    };
    let unquoted_ident = Identifier {
        span: Default::default(),
        name: "MixedCase".to_string(),
        quote: None,
        ident_type: Default::default(),
    };
    write_normalized_identifier(
        &mut file,
        "quoted",
        &quoted_ident,
        &case_insensitive_context,
    )?;
    write_normalized_identifier(
        &mut file,
        "unquoted",
        &unquoted_ident,
        &case_insensitive_context,
    )?;
    writeln!(file)?;

    write_case_title(
        &mut file,
        "repeated_normalization_preserves_quotedness",
        "Running normalization across multiple phases should not strip quote information from quoted identifiers.",
    )?;
    let mixed_sensitivity_context = NameResolutionContext {
        unquoted_ident_case_sensitive: false,
        quoted_ident_case_sensitive: true,
        deny_column_reference: false,
    };
    let original = Identifier {
        span: Default::default(),
        name: "MixedCaseIdentifier".to_string(),
        quote: Some('"'),
        ident_type: Default::default(),
    };
    let first = case_insensitive_context.normalize_identifier(&original);
    let second = mixed_sensitivity_context.normalize_identifier(&first);
    let third = case_insensitive_context.normalize_identifier(&second);
    writeln!(
        file,
        "phase1: name={} quote={}",
        first.name,
        first.quote.unwrap_or('-')
    )?;
    writeln!(
        file,
        "phase2: name={} quote={}",
        second.name,
        second.quote.unwrap_or('-')
    )?;
    writeln!(
        file,
        "phase3: name={} quote={}",
        third.name,
        third.quote.unwrap_or('-')
    )?;
    writeln!(file)?;

    write_case_title(
        &mut file,
        "display_ident_quotes_unicode_uppercase_when_needed",
        "Rendering must keep quotes when dropping them would make reparsing change identifier case.",
    )?;
    let quoted_case_sensitive_context = NameResolutionContext {
        unquoted_ident_case_sensitive: false,
        quoted_ident_case_sensitive: true,
        deny_column_reference: false,
    };
    write_context(&mut file, &quoted_case_sensitive_context)?;
    let rendered = display_ident(
        "Ж",
        false,
        quoted_case_sensitive_context.quoted_ident_case_sensitive,
        Dialect::PostgreSQL,
    );
    let reparsed_unquoted = Identifier {
        span: Default::default(),
        name: "Ж".to_string(),
        quote: None,
        ident_type: Default::default(),
    };
    writeln!(file, "rendered: {rendered}")?;
    write_normalized_identifier(
        &mut file,
        "reparsed_unquoted",
        &reparsed_unquoted,
        &quoted_case_sensitive_context,
    )?;
    writeln!(file)?;

    Ok(())
}

/// An identifier the code builds for a resolved name resolves to that name again when
/// the AST is persisted and parsed back.
#[test]
fn test_resolved_identifier_parses_back() -> Result<()> {
    let context = NameResolutionContext::default();
    for name in [
        "pan", "Pan", "my col", "from", "row", "select", "default", "a`b", r#"a\"b"#, "列", "~",
    ] {
        let ident = Identifier::resolved(None, name);
        let sql = format!(
            "SELECT {ident} FROM {ident}.t",
            ident = format_sql(&ident, FormatOptions::PERSISTED)?
        );
        let (Statement::Query(query), _) = parse_sql(&tokenize_sql(&sql)?, Dialect::MySQL)? else {
            panic!("{sql}");
        };
        let SetExpr::Select(select) = &query.body else {
            panic!("{sql}");
        };
        let SelectTarget::AliasedExpr { expr, .. } = &select.select_list[0] else {
            panic!("{sql}");
        };
        let Expr::ColumnRef {
            column:
                ColumnRef {
                    column: ColumnID::Name(column),
                    ..
                },
            ..
        } = expr.as_ref()
        else {
            panic!("{sql}");
        };
        assert_eq!(context.normalize_identifier(column).name, name, "{sql}");
        let TableReference::Table { table, .. } = &select.from[0] else {
            panic!("{sql}");
        };
        let database = table.database.as_ref().unwrap();
        assert_eq!(context.normalize_identifier(database).name, name, "{sql}");
    }
    Ok(())
}

fn contexts() -> Vec<NameResolutionContext> {
    let mut contexts = vec![];
    for unquoted_ident_case_sensitive in [false, true] {
        for quoted_ident_case_sensitive in [false, true] {
            contexts.push(NameResolutionContext {
                unquoted_ident_case_sensitive,
                quoted_ident_case_sensitive,
                deny_column_reference: false,
            });
        }
    }
    contexts
}

const NAMES: [&str; 18] = [
    "pan",
    "Pan",
    "PAN",
    "列",
    "Ä",
    "my col",
    "My Col",
    "a`b",
    r#"a\"b"#,
    "from",
    "FROM",
    "Row",
    "div",
    "DIV",
    "top",
    "Current_Date",
    "default",
    "Database",
];

/// The databases of `SELECT <database>.t.c FROM <database>.t`, written with `database`,
/// when it parses to a statement of that form.
fn databases_of(database: &str, dialect: Dialect) -> Option<[Identifier; 2]> {
    let sql = format!("SELECT {database}.t.c FROM {database}.t");
    let (Statement::Query(query), _) = parse_sql(&tokenize_sql(&sql).ok()?, dialect).ok()? else {
        return None;
    };
    let SetExpr::Select(select) = &query.body else {
        return None;
    };
    let [SelectTarget::AliasedExpr { expr, alias: None }] = select.select_list.as_slice() else {
        return None;
    };
    let Expr::ColumnRef {
        column:
            ColumnRef {
                database: Some(column_database),
                table: Some(column_table),
                column: ColumnID::Name(column),
            },
        ..
    } = expr.as_ref()
    else {
        return None;
    };
    let [TableReference::Table { table, .. }] = select.from.as_slice() else {
        return None;
    };
    (column_table.name == "t" && column.name == "c" && table.table.name == "t")
        .then(|| Some([column_database.clone(), table.database.clone()?]))?
}

/// Written as SQL text and parsed back with the same settings, the identifier that a
/// context builds for a resolved name resolves to that name whenever an identifier for
/// the name can, and it is unquoted whenever the unquoted name resolves to it.
#[test]
fn test_resolved_identifier_resolves_back_with_the_same_settings() -> Result<()> {
    for context in contexts() {
        for name in NAMES {
            let ident = context.resolved_identifier(None, name);
            let written = format_sql(&ident, FormatOptions::PERSISTED)?;
            for dialect in [Dialect::PostgreSQL, Dialect::MySQL] {
                let resolves = |databases: Option<[Identifier; 2]>| {
                    databases.is_some_and(|databases| {
                        databases
                            .iter()
                            .all(|database| context.normalize_identifier(database).name == name)
                    })
                };
                let verbatim_resolves = resolves(databases_of(name, dialect));
                let quoted_resolves = resolves(databases_of(
                    &format!("`{}`", name.replace('`', "``")),
                    dialect,
                ));
                let case = format!("{name:?} {dialect:?} {context:?}: {written}");
                assert_eq!(
                    resolves(databases_of(&written, dialect)),
                    verbatim_resolves || quoted_resolves,
                    "{case}"
                );
                if verbatim_resolves {
                    assert!(!ident.is_quoted(), "{case}");
                }
            }
        }
    }
    Ok(())
}

/// The identifier for the value of `IDENTIFIER($variable)` is the unquoted identifier for
/// the value, as it was, except for a reserved keyword. A reserved keyword is quoted when
/// the quoted identifier resolves as the unquoted one does, so that it reads back as that
/// identifier.
#[test]
fn test_variable_value_identifier() -> Result<()> {
    for context in contexts() {
        for name in NAMES {
            let unquoted = Identifier::unquoted(None, name);
            let ident = variable_value_identifier(&context, None, name.to_string());
            let resolved = context.normalize_identifier(&unquoted).name;
            if !ident.is_quoted() {
                assert_eq!(ident, unquoted, "{name}");
                if is_reserved_keyword(name) {
                    // No quoted identifier resolves to `resolved`.
                    assert!(!context.quoted_ident_case_sensitive, "{name} {context:?}");
                    assert_ne!(resolved, resolved.to_lowercase(), "{name} {context:?}");
                }
                continue;
            }

            assert!(is_reserved_keyword(name), "{name}");
            assert_eq!(
                context.normalize_identifier(&ident).name,
                resolved,
                "{name}"
            );
            let sql = format!(
                "SELECT {ident} FROM t",
                ident = format_sql(&ident, FormatOptions::PERSISTED)?
            );
            let (Statement::Query(query), _) = parse_sql(&tokenize_sql(&sql)?, Dialect::MySQL)?
            else {
                panic!("{sql}");
            };
            let SetExpr::Select(select) = &query.body else {
                panic!("{sql}");
            };
            let SelectTarget::AliasedExpr { expr, .. } = &select.select_list[0] else {
                panic!("{sql}");
            };
            let Expr::ColumnRef {
                column:
                    ColumnRef {
                        column: ColumnID::Name(column),
                        ..
                    },
                ..
            } = expr.as_ref()
            else {
                panic!("{sql}");
            };
            assert_eq!(
                column,
                &Identifier {
                    span: column.span,
                    ..ident.clone()
                },
                "{sql}"
            );
        }
    }
    Ok(())
}
