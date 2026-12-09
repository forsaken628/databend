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

use std::fmt::Display;
use std::fmt::Formatter;
use std::iter::Peekable;
use std::str::FromStr;

use crate::parser::Dialect;
use crate::parser::token::TokenKind;
use crate::parser::token::is_ident_continue;
use crate::parser::token::is_ident_start;
use crate::parser::token::is_ident_token;
use crate::parser::token::word_token_kind;

// An identifier does not need quoting if it matches the rules defined by
// is_ident_start / is_ident_continue (ASCII letters, underscore, digits, `$`,
// plus any Unicode Alphabetic character — CJK, Cyrillic, etc.), and is lexed as one
// identifier or keyword token, see `plain_name_kind`.
//
// There are also two known special cases in Databend which do not require quoting:
// - "~" is a valid stage name
// - '$' is a valid character in some system functions
pub fn ident_needs_quote(ident: &str) -> bool {
    // avoid quote the special identifier "~" which is an available stage name
    ident != "~" && plain_name_kind(ident).is_none()
}

/// The kind of the token that `name` is lexed as, an identifier or a keyword, if `name`
/// is a plain name: made of identifier characters and lexed as one such token.
fn plain_name_kind(name: &str) -> Option<TokenKind> {
    let mut chars = name.chars();
    let first = chars.next()?;
    if !is_ident_start(first) || !chars.all(is_ident_continue) {
        return None;
    }
    word_token_kind(name)
}

/// Whether `name` must be quoted to be read back as this one identifier wherever an
/// identifier can be, other than in an expression (see `resolved_name_quote`): the
/// strictest position, see [`NamePosition::ColumnQualifier`].
pub fn ident_needs_quote_anywhere(name: &str) -> bool {
    ident_needs_quote_at(name, NamePosition::ColumnQualifier)
}

/// A position of an identifier in SQL text, as far as whether a name there must be
/// quoted to read back as that one identifier. The parser reads an identifier at a
/// position with the keywords [`NamePosition::reserves`] there, so code that writes a
/// name quotes it by the same rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamePosition {
    /// A part of a table reference, `[catalog.][database.]table`, a column name of a
    /// table alias, or the UDF of `GRANT USAGE` or `SHOW GRANTS ON`: read by the
    /// `ident` rule.
    Ident,
    /// A table alias after `AS`: read by the `ident_after_as` rule.
    AfterAs,
    /// The name of the object of `GRANT OWNERSHIP`: read by the `grant_ident` rule,
    /// which also reserves `WAREHOUSE` and `PROCEDURE`.
    GrantObject,
    /// The database or table qualifying a column reference, at the start of an
    /// expression. It is not one parser rule: these keywords are reserved there, or read
    /// as something else at the start of an expression, see
    /// `TokenKind::is_reserved_in_expr`.
    ColumnQualifier,
}

impl NamePosition {
    /// Whether `keyword`, written unquoted at the position, is not read as an identifier.
    pub fn reserves(self, keyword: &TokenKind) -> bool {
        match self {
            NamePosition::Ident => keyword.is_reserved_ident(false),
            NamePosition::AfterAs => keyword.is_reserved_ident(true),
            NamePosition::GrantObject => keyword.is_grant_reserved_ident(false, true),
            NamePosition::ColumnQualifier => {
                keyword.is_reserved_ident(false) || keyword.is_reserved_in_expr()
            }
        }
    }
}

/// Whether `name` must be quoted at `position` to read back as this one identifier: it
/// is not a plain name, or it is a keyword the position reserves.
///
/// Quoting a name can change what it resolves to, so a name is only quoted where it
/// must be. Where it does not have to be, the name the code writes unquoted resolves as
/// one the user writes unquoted there.
pub fn ident_needs_quote_at(name: &str, position: NamePosition) -> bool {
    if name == "~" {
        return true;
    }
    match plain_name_kind(name) {
        None => true,
        Some(TokenKind::Ident) => false,
        Some(keyword) => position.reserves(&keyword),
    }
}

/// The quote of an identifier for `name`, a name that is already resolved, so that it
/// resolves to `name` again when bound or written as SQL text and parsed, wherever it
/// is in an expression: a name with an uppercase letter, or that is not lexed as one
/// identifier token (see `is_ident_token`), such as any keyword, is quoted.
///
/// A quoted identifier resolves as written when `quoted_ident_case_sensitive` is set,
/// which is the default. A quoted lowercase name resolves to itself in every setting.
pub fn resolved_name_quote(name: &str) -> Option<char> {
    (name != name.to_lowercase() || !is_ident_token(name)).then_some('`')
}

/// The quote of an identifier for `name`, a name that is already resolved, written as
/// the catalog, database or table of a table reference or a column reference, or as a
/// table alias or its column names: a name with an uppercase letter, or for which
/// [`ident_needs_quote_anywhere`] holds, is quoted.
///
/// A keyword that is not reserved as an identifier reads back as an identifier at these
/// positions, so it is written unquoted as before; [`resolved_name_quote`] is the quote
/// for any other position.
pub fn resolved_qualifier_quote(name: &str) -> Option<char> {
    (name != name.to_lowercase() || ident_needs_quote_anywhere(name)).then_some('`')
}

pub fn display_ident(
    name: &str,
    force_quoted_ident: bool,
    quoted_ident_case_sensitive: bool,
    dialect: Dialect,
) -> String {
    // Db-s -> "Db-s" ; dbs -> dbs
    // Quote the identifier if it would change under to_lowercase(), so that
    // round-tripping through normalize_identifier (which lowercases unquoted
    // idents) preserves the original name.  This covers both uppercase (Lu)
    // and titlecase (Lt) Unicode characters — e.g. ǅ (U+01C5).
    if name != name.to_lowercase() && quoted_ident_case_sensitive
        || ident_needs_quote(name)
        || force_quoted_ident
    {
        QuotedIdent(name, dialect.default_ident_quote()).to_string()
    } else {
        name.to_string()
    }
}

pub fn ident_opt_quote(
    name: &str,
    force_quoted_ident: bool,
    quoted_ident_case_sensitive: bool,
    dialect: Dialect,
) -> Option<char> {
    if name != name.to_lowercase() && quoted_ident_case_sensitive
        || ident_needs_quote(name)
        || force_quoted_ident
    {
        Some(dialect.default_ident_quote())
    } else {
        None
    }
}

pub struct QuotedIdent<T: AsRef<str>>(pub T, pub char);

impl FromStr for QuotedIdent<String> {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut chars = s.chars();

        let quote = chars.next().ok_or(())?;

        if chars.next_back().ok_or(())? != quote {
            return Err(());
        }

        let mut output = String::new();

        while let Some(c) = chars.next() {
            if c == quote && chars.next() != Some(quote) {
                return Err(());
            }
            output.push(c);
        }

        Ok(QuotedIdent(output, quote))
    }
}

impl<T: AsRef<str>> Display for QuotedIdent<T> {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        let QuotedIdent(ident, quote) = self;
        let ident = ident.as_ref();

        write!(f, "{}", quote)?;
        for c in ident.chars() {
            if c == *quote {
                write!(f, "{}", quote)?;
            }
            write!(f, "{}", c)?;
        }
        write!(f, "{}", quote)
    }
}

pub struct QuotedString<T: AsRef<str>>(pub T, pub char);

impl FromStr for QuotedString<String> {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut chars = s.chars();

        let quote = chars.next().ok_or(())?;

        if chars.next_back().ok_or(())? != quote {
            return Err(());
        }

        let mut chars = chars.peekable();
        let mut output = String::new();

        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next() {
                    Some('b') => output.push('\u{0008}'),
                    Some('f') => output.push('\u{000C}'),
                    Some('n') => output.push('\n'),
                    Some('r') => output.push('\r'),
                    Some('t') => output.push('\t'),
                    Some('\'') => output.push('\''),
                    Some('"') => output.push('"'),
                    Some('\\') => output.push('\\'),
                    Some('u') => output.push(unescape_unicode(&mut chars).ok_or(())?),
                    Some('x') => output.push(unescape_byte(&mut chars).ok_or(())?),
                    Some(c) if c.is_digit(8) => output.push(unescape_octal(c, &mut chars)),
                    Some(c) => {
                        output.push('\\');
                        output.push(c);
                    }
                    None => {
                        output.push('\\');
                    }
                };
            } else if c == quote {
                if chars.next() != Some(quote) {
                    return Err(());
                }
                output.push(quote);
            } else {
                output.push(c);
            }
        }

        Ok(QuotedString(output, quote))
    }
}

impl<T: AsRef<str>> Display for QuotedString<T> {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        let QuotedString(s, quote) = self;
        let s = s.as_ref();

        write!(f, "{}", quote)?;
        for c in s.chars() {
            match c {
                '\t' => write!(f, "\\t")?,
                '\r' => write!(f, "\\r")?,
                '\n' => write!(f, "\\n")?,
                '\\' => write!(f, "\\\\")?,
                '\x00'..='\x1F' => write!(f, "\\x{:02x}", c as u8)?,
                c if c == *quote => write!(f, "\\{}", quote)?,
                _ => write!(f, "{}", c)?,
            }
        }
        write!(f, "{}", quote)
    }
}

fn unescape_unicode(chars: &mut Peekable<impl Iterator<Item = char>>) -> Option<char> {
    let mut code = 0;

    for c in chars.take(4) {
        code = code * 16 + c.to_digit(16)?;
    }

    char::from_u32(code)
}

fn unescape_byte(chars: &mut Peekable<impl Iterator<Item = char>>) -> Option<char> {
    let mut byte = 0;

    for c in chars.take(2) {
        byte = byte * 16 + c.to_digit(16)?;
    }

    char::from_u32(byte)
}

fn unescape_octal(c1: char, chars: &mut Peekable<impl Iterator<Item = char>>) -> char {
    let mut oct = c1.to_digit(8).unwrap();

    while let Some(c) = chars.peek() {
        if let Some(digit) = c.to_digit(8) {
            oct = oct * 8 + digit;
            chars.next();
        } else {
            break;
        }
    }

    char::from_u32(oct).unwrap()
}

pub struct AtString<T: AsRef<str>>(pub T);

impl FromStr for AtString<String> {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut chars = s.chars();

        if chars.next() != Some('@') {
            return Err(());
        }

        let mut output = String::new();

        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next() {
                    Some(' ') => output.push(' '),
                    Some('\t') => output.push('\t'),
                    Some('\'') => output.push('\''),
                    Some('\"') => output.push('\"'),
                    Some('\\') => output.push('\\'),
                    Some(c) => {
                        output.push('\\');
                        output.push(c);
                    }
                    None => {
                        output.push('\\');
                    }
                }
            } else {
                output.push(c);
            }
        }

        Ok(AtString(output))
    }
}

impl<T: AsRef<str>> Display for AtString<T> {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        let AtString(s) = self;
        let s = s.as_ref();

        write!(f, "@")?;
        for c in s.chars() {
            match c {
                ' ' => write!(f, "\\ ")?,
                '\t' => write!(f, "\\t")?,
                '\'' => write!(f, "\\'")?,
                '"' => write!(f, "\\\"")?,
                '\\' => write!(f, "\\\\")?,
                c => write!(f, "{}", c)?,
            }
        }
        Ok(())
    }
}
