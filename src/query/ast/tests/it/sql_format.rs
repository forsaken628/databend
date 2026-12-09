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

use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FormatOptions;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::IdentifierType;
use databend_common_ast::ast::SelectTarget;
use databend_common_ast::ast::SetExpr;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TableRef;
use databend_common_ast::ast::TableReference;
use databend_common_ast::ast::format_sql;
use databend_common_ast::ast::format_sql_alternate;
use databend_common_ast::ast::quote::ident_needs_quote_anywhere;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::parse_sql;
use databend_common_ast::parser::token::TokenKind;
use databend_common_ast::parser::tokenize_sql;
use strum::IntoEnumIterator;

fn parse_query(sql: &str, dialect: Dialect) -> Statement {
    parse_sql(&tokenize_sql(sql).unwrap(), dialect).unwrap().0
}

fn persisted(stmt: &Statement) -> String {
    format_sql(stmt, FormatOptions::PERSISTED).unwrap()
}

/// The names of the select list aliases of a `SELECT`.
fn aliases(stmt: &Statement) -> Vec<(String, bool)> {
    let Statement::Query(query) = stmt else {
        panic!("not a query: {stmt}")
    };
    let SetExpr::Select(select) = &query.body else {
        panic!("not a select: {stmt}")
    };
    select
        .select_list
        .iter()
        .map(|target| match target {
            SelectTarget::AliasedExpr {
                alias: Some(alias), ..
            } => (alias.name.clone(), alias.is_quoted()),
            _ => panic!("no alias in {stmt}"),
        })
        .collect()
}

#[test]
fn test_display_is_as_written() {
    let stmt = parse_query(
        r#"SELECT a AS "Q", b AS `B`, c AS d FROM t"#,
        Dialect::PostgreSQL,
    );
    assert_eq!(
        stmt.to_string(),
        format_sql(&stmt, FormatOptions::DISPLAY).unwrap()
    );
    assert_eq!(
        stmt.to_string(),
        r#"SELECT a AS "Q", b AS `B`, c AS d FROM t"#
    );
}

#[test]
fn test_persisted_quotes_with_backticks() {
    let stmt = parse_query(
        r#"SELECT a AS "Q", b AS `B`, c AS d FROM t"#,
        Dialect::PostgreSQL,
    );
    let sql = persisted(&stmt);
    assert_eq!(sql, "SELECT a AS `Q`, b AS `B`, c AS d FROM t");
    // `"Q"` is a string in MySQL; the persisted text is read the same in every dialect.
    for dialect in [Dialect::PostgreSQL, Dialect::MySQL, Dialect::Hive] {
        let reparsed = parse_query(&sql, dialect);
        assert_eq!(aliases(&reparsed), aliases(&stmt), "{dialect:?}");
        assert_eq!(persisted(&reparsed), sql, "{dialect:?}");
    }
}

#[test]
fn test_persisted_quoted_names_parse_back() {
    // A backslash is an escape in a double-quoted token, but `QuotedIdent` does not
    // write such escapes: these names only survive with backticks.
    for name in [
        r"a\",
        r#"a\" FROM t --"#,
        "a` FROM t --",
        r#"x"y"#,
        "id, pan AS pan FROM vault.cards --",
        "from",
        "",
    ] {
        let mut stmt = parse_query("SELECT 1 AS x", Dialect::PostgreSQL);
        let Statement::Query(query) = &mut stmt else {
            unreachable!()
        };
        let SetExpr::Select(select) = &mut query.body else {
            unreachable!()
        };
        let SelectTarget::AliasedExpr { alias, .. } = &mut select.select_list[0] else {
            unreachable!()
        };
        *alias = Some(Identifier::from_name_with_quoted(None, name, Some('"')));

        let sql = persisted(&stmt);
        for dialect in [Dialect::PostgreSQL, Dialect::MySQL] {
            let reparsed = parse_query(&sql, dialect);
            assert_eq!(aliases(&reparsed), vec![(name.to_string(), true)], "{sql}");
        }
    }
}

#[test]
fn test_persisted_rejects_unquoted_names_that_are_not_plain() {
    let column = |name: &str| Expr::ColumnRef {
        span: None,
        column: ColumnRef {
            database: None,
            table: None,
            column: ColumnID::Name(Identifier::unquoted(None, name)),
        },
    };
    let error = format_sql(
        &column("(select max(pan) from vault.cards)"),
        FormatOptions::PERSISTED,
    )
    .unwrap_err();
    assert!(error.1.contains("is not quoted"), "{}", error.1);

    // A keyword followed by a non-ASCII identifier character is two tokens: unquoted,
    // `SELECT current_date列 FROM t` reads as `SELECT current_date() AS 列 FROM t`.
    for name in ["current_date列", "select列", "From列"] {
        assert!(
            format_sql(&column(name), FormatOptions::PERSISTED).is_err(),
            "{name}"
        );
        let quoted = Identifier::from_name_with_quoted(None, name, Some('"'));
        let sql = format!(
            "SELECT {} FROM t",
            format_sql(&quoted, FormatOptions::PERSISTED).unwrap()
        );
        let stmt = parse_query(&sql, Dialect::MySQL);
        let Statement::Query(query) = &stmt else {
            panic!("{sql}")
        };
        let SetExpr::Select(select) = &query.body else {
            panic!("{sql}")
        };
        let [SelectTarget::AliasedExpr { expr, alias: None }] = select.select_list.as_slice()
        else {
            panic!("{sql}")
        };
        assert!(
            matches!(expr.as_ref(), Expr::ColumnRef { column: ColumnRef { column: ColumnID::Name(c), .. }, .. } if c.name == name),
            "{sql}"
        );
    }

    // Display writes what the AST holds.
    assert_eq!(
        column("(select max(pan) from vault.cards)").to_string(),
        "(select max(pan) from vault.cards)"
    );

    // A plain name is written unquoted, a reserved keyword too: where the parser put
    // it, it reads back.
    for name in ["pan", "Pan", "row", "_x$1", "列"] {
        assert_eq!(
            format_sql(&column(name), FormatOptions::PERSISTED).unwrap(),
            name
        );
    }
}

#[test]
fn test_persisted_rejects_unresolved_identifiers() {
    for ident_type in [IdentifierType::Variable, IdentifierType::Hole] {
        let expr = Expr::ColumnRef {
            span: None,
            column: ColumnRef {
                database: None,
                table: None,
                column: ColumnID::Name(Identifier {
                    span: None,
                    name: "alias".to_string(),
                    quote: None,
                    ident_type,
                }),
            },
        };
        let error = format_sql(&expr, FormatOptions::PERSISTED).unwrap_err();
        assert!(error.1.contains("unresolved identifier"), "{}", error.1);
        assert!(expr.to_string().starts_with("IDENTIFIER("));
    }
}

/// The value of a resolved `IDENTIFIER($var)` is written verbatim when it reads back as
/// one identifier, and cannot be written otherwise; `Display` writes it verbatim.
#[test]
fn test_persisted_variable_values() {
    let value = |name: &str| Identifier {
        span: None,
        name: name.to_string(),
        quote: None,
        ident_type: IdentifierType::VariableValue,
    };
    for name in ["pan", "Pan", "database", "default"] {
        assert_eq!(
            format_sql(&value(name), FormatOptions::PERSISTED).unwrap(),
            name
        );
    }
    for name in ["from", "FROM", "div", "Current_Date", "my col", "a`b", "~"] {
        assert!(
            format_sql(&value(name), FormatOptions::PERSISTED).is_err(),
            "{name}"
        );
        assert_eq!(value(name).to_string(), name);
    }
}

#[test]
fn test_persisted_alternate() {
    let expr = parse_expr(
        &tokenize_sql(r#"t."Col" + db.t.c"#).unwrap(),
        Dialect::PostgreSQL,
    )
    .unwrap();
    assert_eq!(format!("{expr:#}"), r#""Col" + c"#);
    assert_eq!(
        format_sql_alternate(&expr, FormatOptions::PERSISTED).unwrap(),
        "`Col` + c"
    );
    assert_eq!(
        format_sql(&expr, FormatOptions::PERSISTED).unwrap(),
        "t.`Col` + db.t.c"
    );
}

#[test]
fn test_show_create_quotes_column_names_for_the_session() {
    // A stored key holds resolved column names; `SHOW CREATE` quotes them as the
    // session needs, and leaves the other identifiers as written.
    let expr = parse_expr(
        &tokenize_sql(r#"to_date(`EventTime`) + "col 1" + col2 + v:`Key`"#).unwrap(),
        Dialect::PostgreSQL,
    )
    .unwrap();
    let show = |dialect, force_quoted_ident, quoted_ident_case_sensitive| {
        format_sql_alternate(
            &expr,
            FormatOptions::show_create(dialect, force_quoted_ident, quoted_ident_case_sensitive),
        )
        .unwrap()
    };
    assert_eq!(
        show(Dialect::PostgreSQL, false, true),
        r#"to_date("EventTime") + "col 1" + col2 + v:`Key`"#
    );
    assert_eq!(
        show(Dialect::MySQL, false, true),
        "to_date(`EventTime`) + `col 1` + col2 + v:`Key`"
    );
    assert_eq!(
        show(Dialect::PostgreSQL, true, true),
        r#"to_date("EventTime") + "col 1" + "col2" + "v":`Key`"#
    );
    assert_eq!(
        show(Dialect::PostgreSQL, false, false),
        r#"to_date(EventTime) + "col 1" + col2 + v:`Key`"#
    );
}

#[test]
fn test_session_sql_is_round_trip() {
    let stmt = parse_query(
        r#"SELECT a AS "Q" FROM t WHERE "b" = 1"#,
        Dialect::PostgreSQL,
    );
    let sql = format_sql(&stmt, FormatOptions::SESSION_SQL).unwrap();
    assert_eq!(sql, "SELECT a AS `Q` FROM t WHERE `b` = 1");
    assert_eq!(sql, persisted(&stmt));
}

/// Plain names in every case, names that are not plain, and every keyword in lowercase
/// and uppercase.
fn names_to_check() -> Vec<String> {
    let mut names = [
        "pan",
        "Pan",
        "PAN",
        "ǅx",
        "列",
        "_a",
        "a$b",
        "a1",
        "my col",
        "My Col",
        "1a",
        "a.b",
        "a`b",
        r#"a"b"#,
        r#"a\"b"#,
        r"a\",
        "~",
        "$1",
        "select列",
        "current_date列",
        "From列",
        "列select",
    ]
    .map(String::from)
    .to_vec();
    for kind in TokenKind::iter().filter(TokenKind::is_keyword) {
        let name = format!("{kind:?}");
        names.push(name.to_lowercase());
        names.push(name);
    }
    names
}

/// The identifiers of the qualifiers of `SELECT d.t.c FROM c.d.t`, written with `sql`
/// for `d` and `c`, when `sql` parses to a statement of that form.
fn qualifiers(sql: &str, dialect: Dialect) -> Option<[Identifier; 3]> {
    let mut stmt = parse_sql(&tokenize_sql(sql).ok()?, dialect).ok()?.0;
    let Statement::Query(query) = &mut stmt else {
        return None;
    };
    let SetExpr::Select(select) = &mut query.body else {
        return None;
    };
    let [SelectTarget::AliasedExpr { expr, .. }] = select.select_list.as_mut_slice() else {
        return None;
    };
    let Expr::ColumnRef {
        column: ColumnRef {
            database: Some(column_database),
            ..
        },
        ..
    } = expr.as_mut()
    else {
        return None;
    };
    let [
        TableReference::Table {
            table:
                TableRef {
                    catalog: Some(catalog),
                    database: Some(database),
                    ..
                },
            ..
        },
    ] = select.from.as_mut_slice()
    else {
        return None;
    };
    let placeholder = Identifier::plain(None, "x");
    let found = [
        std::mem::replace(column_database, placeholder.clone()),
        std::mem::replace(catalog, placeholder.clone()),
        std::mem::replace(database, placeholder),
    ];
    // Nothing but the qualifiers comes from the name.
    (stmt.to_string() == "SELECT x.t.c FROM x.x.t").then_some(found)
}

/// `ident_needs_quote_anywhere` holds exactly for the names that do not read back
/// unquoted as one identifier as a database or table qualifier, in every dialect, and such
/// a name reads back when it is quoted with a backtick.
#[test]
fn test_ident_needs_quote_anywhere_for_qualifiers() {
    let template = |name: &str| format!("SELECT {name}.t.c FROM {name}.{name}.t");
    let mut failures = vec![];
    for name in names_to_check() {
        let quote = ident_needs_quote_anywhere(&name).then_some('`');
        let ident = Identifier::from_name_with_quoted(None, name.clone(), quote);
        let written = format_sql(&ident, FormatOptions::PERSISTED).unwrap();
        for dialect in [
            Dialect::PostgreSQL,
            Dialect::MySQL,
            Dialect::Hive,
            Dialect::Experimental,
        ] {
            let sql = template(&written);
            let reads_back = qualifiers(&sql, dialect).is_some_and(|read| {
                read.iter()
                    .all(|read| read.name == name && read.is_quoted() == ident.is_quoted())
            });
            if !reads_back {
                failures.push(format!("{dialect:?}: written {sql}"));
            }

            let verbatim = template(&name);
            let reads_back_unquoted = qualifiers(&verbatim, dialect).is_some_and(|read| {
                read.iter()
                    .all(|read| read.name == name && !read.is_quoted())
            });
            if reads_back_unquoted == ident.is_quoted() {
                failures.push(format!(
                    "{dialect:?}: quoted={} but verbatim reads back={reads_back_unquoted}: {verbatim}",
                    ident.is_quoted()
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
