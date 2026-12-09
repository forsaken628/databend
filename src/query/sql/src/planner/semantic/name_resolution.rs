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

use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::MapAccessor;
use databend_common_ast::ast::quote::ident_needs_quote;
use databend_common_ast::ast::quote::ident_needs_quote_anywhere;
use databend_common_ast::ast::quote::resolved_name_quote;
use databend_common_ast::parser::token::is_reserved_keyword;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_settings::Settings;
use derive_visitor::VisitorMut;

#[derive(Debug, Clone)]
pub struct NameResolutionContext {
    pub unquoted_ident_case_sensitive: bool,
    pub quoted_ident_case_sensitive: bool,
    pub deny_column_reference: bool,
}

pub enum NameResolutionSuggest {
    Quoted,
    Unquoted,
}

impl NameResolutionContext {
    /// Resolve already-persisted identifiers without folding their stored names.
    pub fn preserve_identifier_case() -> Self {
        Self {
            unquoted_ident_case_sensitive: true,
            quoted_ident_case_sensitive: true,
            deny_column_reference: false,
        }
    }

    /// The names of the parameters of a lambda, normalized as the names that
    /// refer to them in its body are.
    pub fn normalize_lambda_params(&self, params: &[Identifier]) -> Vec<String> {
        params
            .iter()
            .map(|param| self.normalize_identifier(param).name)
            .collect()
    }

    // Rely on identifier normalization preserving quote information.
    pub fn is_case_sensitive(&self, ident: &Identifier) -> bool {
        (ident.is_quoted() && self.quoted_ident_case_sensitive)
            || (!ident.is_quoted() && self.unquoted_ident_case_sensitive)
    }

    pub fn normalize_identifier(&self, ident: &Identifier) -> Identifier {
        if (ident.is_quoted() && self.quoted_ident_case_sensitive)
            || (!ident.is_quoted() && self.unquoted_ident_case_sensitive)
        {
            ident.clone()
        } else {
            Identifier {
                span: ident.span,
                name: ident.name.to_lowercase(),
                quote: ident.quote,
                ident_type: ident.ident_type,
            }
        }
    }

    /// An identifier that resolves to `name` in this context, written as SQL text and
    /// parsed back with the same settings: unquoted where that resolves to `name`, which
    /// keeps the identifier code wrote before for every name it was right for, and quoted
    /// otherwise.
    ///
    /// This is the inverse of [`Self::normalize_identifier`] for the same settings. The
    /// names of databases, tables and columns are stored in meta as identifiers resolved
    /// by that rule with the settings of the session that creates them, and SQL text
    /// that names them is resolved by it again. This core rule assumes that the settings
    /// do not change between writing and reading; reading with other settings is known
    /// to resolve names differently. Code that writes a resolved name as SQL text keeps
    /// to the same assumption, so that the text names what the name does under the
    /// settings it was written with.
    ///
    /// No identifier resolves to a name with an uppercase letter when neither unquoted
    /// nor quoted identifiers are case sensitive. Such a name is quoted only when it does
    /// not read back unquoted as one identifier.
    pub fn resolved_identifier(&self, span: Span, name: impl Into<String>) -> Identifier {
        let name = name.into();
        let quote = (ident_needs_quote_anywhere(&name)
            || (!self.unquoted_ident_case_sensitive
                && self.quoted_ident_case_sensitive
                && name != name.to_lowercase()))
        .then_some('`');
        Identifier::from_name_with_quoted(span, name, quote)
    }

    pub fn not_found_suggest(&self, ident: &Identifier) -> Option<NameResolutionSuggest> {
        if !ident.name.chars().any(|c| c.is_uppercase()) {
            return None;
        }
        match (
            self.unquoted_ident_case_sensitive,
            self.quoted_ident_case_sensitive,
            ident.is_quoted(),
        ) {
            (false, true, false) => Some(NameResolutionSuggest::Quoted),
            (true, false, true) if !ident_needs_quote(&ident.name) => {
                Some(NameResolutionSuggest::Unquoted)
            }
            _ => None,
        }
    }
}

impl Default for NameResolutionContext {
    fn default() -> Self {
        Self {
            unquoted_ident_case_sensitive: false,
            quoted_ident_case_sensitive: true,
            deny_column_reference: false,
        }
    }
}

impl TryFrom<&Settings> for NameResolutionContext {
    type Error = databend_common_exception::ErrorCode;

    fn try_from(settings: &Settings) -> databend_common_exception::Result<Self> {
        let unquoted_ident_case_sensitive = settings.get_unquoted_ident_case_sensitive()?;
        let quoted_ident_case_sensitive = settings.get_quoted_ident_case_sensitive()?;

        Ok(Self {
            unquoted_ident_case_sensitive,
            quoted_ident_case_sensitive,
            deny_column_reference: false,
        })
    }
}

/// Normalize identifier with given `NameResolutionContext`
pub fn normalize_identifier(ident: &Identifier, context: &NameResolutionContext) -> Identifier {
    context.normalize_identifier(ident)
}

pub fn compare_table_name(
    table_name1: &str,
    table_name2: &str,
    context: &NameResolutionContext,
) -> bool {
    if context.unquoted_ident_case_sensitive || !context.quoted_ident_case_sensitive {
        table_name1 == table_name2
    } else {
        table_name1.to_lowercase() == table_name2.to_lowercase()
    }
}

#[derive(VisitorMut)]
#[visitor(Identifier(enter), MapAccessor)]
pub struct IdentifierNormalizer<'a> {
    ctx: &'a NameResolutionContext,
    in_map_accessor: bool,
}

impl<'a> IdentifierNormalizer<'a> {
    pub fn new(ctx: &'a NameResolutionContext) -> Self {
        Self {
            ctx,
            in_map_accessor: false,
        }
    }

    fn enter_identifier(&mut self, ident: &mut Identifier) {
        // Skip normalization if inside a MapAccessor,
        // because MapAccessor is used to extract internal fields of nested types,
        // altering the case may prevent the desired data from being retrieved.
        if !self.in_map_accessor {
            let normalized_ident = self.ctx.normalize_identifier(ident);
            *ident = normalized_ident;
        }
    }

    fn enter_map_accessor(&mut self, _accessor: &mut MapAccessor) {
        // Set flag to true before processing the identifier inside the accessor
        self.in_map_accessor = true;
    }

    fn exit_map_accessor(&mut self, _accessor: &mut MapAccessor) {
        // Reset the flag after processing
        self.in_map_accessor = false;
    }
}

#[derive(VisitorMut)]
#[visitor(Identifier(enter))]
pub struct VariableNormalizer<'a> {
    pub ctx: &'a NameResolutionContext,
    pub table_ctx: Arc<dyn TableContext>,
    error: Option<ErrorCode>,
}

impl<'a> VariableNormalizer<'a> {
    pub fn new(ctx: &'a NameResolutionContext, table_ctx: Arc<dyn TableContext>) -> Self {
        Self {
            ctx,
            table_ctx,
            error: None,
        }
    }

    pub fn render_error(&self) -> Result<()> {
        match &self.error {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }

    fn enter_identifier(&mut self, ident: &mut Identifier) {
        if ident.is_variable() {
            let mut normalized_ident = self.ctx.normalize_identifier(ident);

            let scalar = self.table_ctx.get_variable(&normalized_ident.name);
            if let Some(Scalar::String(s)) = scalar {
                normalized_ident = variable_value_identifier(self.ctx, ident.span, s);
            } else {
                self.error = Some(ErrorCode::SemanticError(format!(
                    "invalid variable identifier {} in session",
                    normalized_ident.name
                )));
            }
            *ident = normalized_ident;
        } else if ident.is_hole() {
            self.error = Some(ErrorCode::SemanticError(format!(
                "invalid hole identifier {}, maybe you want to use ${}",
                ident.name, ident.name,
            )));
        }
    }
}

/// The identifier for `value`, the value of the variable of `IDENTIFIER($variable)`.
///
/// The value is a name, not SQL text, and is an unquoted identifier for it, resolved like
/// one. Written as SQL text, a value that is not a plain name cannot be written (see
/// `IdentifierFormat::RoundTrip`), but a plain name that is a reserved keyword would be
/// written as that keyword. Such a value is replaced by the quoted identifier for the
/// name it resolves to, which resolves to that name too and reads back as this one
/// identifier. As for [`NameResolutionContext::resolved_identifier`], this holds for the
/// settings the value is resolved with; it is only done where it does.
pub fn variable_value_identifier(
    ctx: &NameResolutionContext,
    span: Span,
    value: String,
) -> Identifier {
    let unquoted = Identifier::unquoted(span, value);
    if !is_reserved_keyword(&unquoted.name) {
        return unquoted;
    }
    let mut quoted = ctx.normalize_identifier(&unquoted);
    quoted.quote = Some('`');
    // The quoted identifier must resolve as the unquoted one does in this context. It
    // does not for a name with an uppercase letter when unquoted identifiers are case
    // sensitive and quoted ones are not; that name stays as it is.
    if ctx.normalize_identifier(&quoted).name == quoted.name {
        quoted
    } else {
        unquoted
    }
}

/// Normalize column identifiers for storage without changing JSON path keys.
#[derive(VisitorMut)]
#[visitor(ColumnRef(enter))]
pub struct StoredKeyNormalizer<'a> {
    ctx: &'a NameResolutionContext,
}

impl<'a> StoredKeyNormalizer<'a> {
    pub fn new(ctx: &'a NameResolutionContext) -> Self {
        Self { ctx }
    }

    fn enter_column_ref(&mut self, column: &mut ColumnRef) {
        let ColumnID::Name(ident) = &mut column.column else {
            return;
        };
        *ident = self.ctx.normalize_identifier(ident);
        ident.quote = resolved_name_quote(&ident.name);
    }
}
