//! Runtime support used by the generated action code (`grammar/tidb_typed.y`).
use std::any::Any;

use crate::ast::{Datum, FieldAsName};
use crate::gocharset::encoding::Encoding;
use crate::lexer::{TokenValue, unquote_token_bytes};
use crate::span::Span;

/// Catch-all value type for nonterminals whose Go type could not be inferred. `Send + Sync`
/// so that the AST (which embeds placeholder [`Node`]s) can be kept in a session and shared
/// by a plan cache (N2 `Session: Send`, VS1-04).
pub type Item = Box<dyn Any + Send + Sync>;
/// The value of a terminal in an action (`$n` for a token): its id and source range.
pub type Tok = crate::lexer::Tok;

/// Generic placeholder node built by every not-yet-ported action.
pub struct Node {
    /// `"<Rule>#<alternative index>"` of the production in `grammar/tidb_typed.y`.
    pub kind: &'static str,
    /// Source range of the production.
    pub span: Span,
    /// Values of the production's nonterminal children (type-erased).
    pub children: Vec<Item>,
}

impl std::fmt::Debug for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Node({} @{}..{}, {} children)",
            self.kind,
            self.span.start(),
            self.span.end(),
            self.children.len()
        )
    }
}

/// Every nonterminal value type can be built from a placeholder node.
pub trait FromNode {
    fn from_node(n: Node) -> Self;
}

#[inline]
pub fn ph<T: FromNode>(kind: &'static str, span: Span, children: Vec<Item>) -> T {
    T::from_node(Node {
        kind,
        span,
        children,
    })
}

impl<T: FromNode> FromNode for Box<T> {
    fn from_node(n: Node) -> Self {
        Box::new(T::from_node(n))
    }
}
impl<T: FromNode> FromNode for Option<T> {
    fn from_node(n: Node) -> Self {
        Some(T::from_node(n))
    }
}
/// A not-yet-ported list action yields a one-element list holding the placeholder, so the
/// information is never silently dropped (an empty Vec would look like "no items").
impl<T: FromNode> FromNode for Vec<T> {
    fn from_node(n: Node) -> Self {
        vec![T::from_node(n)]
    }
}
impl FromNode for Item {
    fn from_node(n: Node) -> Self {
        Box::new(n)
    }
}
macro_rules! default_from_node {
    ($($t:ty),*) => { $(impl FromNode for $t { fn from_node(_: Node) -> Self { Default::default() } })* };
}
default_from_node!(bool, i64, i32, u64, u32, u16, u8, f64, char, String, ());

/// Source-byte and side-table access used by grammar actions (`$lexer`).
pub trait SrcText {
    /// Raw SQL bytes for `span` (never assumes valid UTF-8).
    fn src_bytes(&self, span: Span) -> &[u8];
    /// Converted token payload from [`crate::lexer::TokenArena`], if any.
    fn token_value(&self, t: &Tok) -> Option<&TokenValue>;
    /// Raw bytes of the `identifier` token ending at `end`, if it carried non-UTF-8 bytes
    /// (for `latin1`/`binary` backtick column aliases in `FieldAsName`).
    fn raw_ident_at_end(&self, end: usize) -> Option<&[u8]>;
    /// Active `@@character_set_client` encoding for this parse.
    fn client_encoding(&self) -> Encoding;
    /// Whether `NO_BACKSLASH_ESCAPES` is active in the current `sql_mode`.
    fn no_backslash_escapes(&self) -> bool {
        false
    }
    /// Trimmed source span of a `SelectField` text (unaliased or aliased) starting at `start` and
    /// ending at the field's last token `end`: extends up to the start of the next token
    /// (preserving trailing comments like `-- x` / `# x` / `/* x */`) and trims both ends with Go's
    /// `strings.TrimSpace` rules, matching Go `parser.y` `FieldList` `Field.SetText`.
    fn field_text_span(&self, start: usize, end: usize) -> Span {
        Span::new(start, end)
    }
}

/// Token text as goyacc's `yylval.ident` would hold it: reads [`TokenArena`] first (already
/// unquoted and converted via `convert2_system` / `convert2_connection`), falling back to
/// raw-byte unquoting on the pure-ASCII fast path. Any non-UTF-8 bytes (`latin1`/`binary`) are
/// mapped per-byte to `U+FFFD` via [`crate::go_utf8_replace_per_byte`].
pub fn tok_text<L: SrcText + ?Sized>(l: &L, t: &Tok) -> String {
    if let Some(val) = l.token_value(t) {
        match val {
            TokenValue::Str(s) => return s.clone(),
            TokenValue::RawBytes(b) => return crate::go_utf8_replace_per_byte(b),
            TokenValue::InvalidError(_) | TokenValue::LexError(_) => {}
        }
    }
    let bytes = unquote_token_bytes(
        l.src_bytes(tok_span(t)),
        l.no_backslash_escapes(),
        l.client_encoding(),
    );
    match String::from_utf8(bytes) {
        Ok(s) => s,
        Err(e) => crate::go_utf8_replace_per_byte(e.as_bytes()),
    }
}

/// String literal token as a [`Datum`] (`Datum::Str` if valid UTF-8, `Datum::RawBytes` otherwise),
/// preserving non-UTF-8 bytes produced by `utf8mb4` client fast path or `latin1`/`binary`.
pub fn tok_string_datum<L: SrcText + ?Sized>(l: &L, t: &Tok) -> Datum {
    if let Some(val) = l.token_value(t) {
        match val {
            TokenValue::Str(s) => return Datum::Str(s.clone()),
            TokenValue::RawBytes(b) => return Datum::RawBytes(b.clone()),
            TokenValue::InvalidError(_) | TokenValue::LexError(_) => {}
        }
    }
    Datum::from_str_bytes(unquote_token_bytes(
        l.src_bytes(tok_span(t)),
        l.no_backslash_escapes(),
        l.client_encoding(),
    ))
}

/// `stringLit` column alias (`FieldAsName`), keeping both the UTF-8 display name and any
/// non-UTF-8 raw wire bytes.
pub fn tok_field_as_name<L: SrcText + ?Sized>(l: &L, t: &Tok) -> FieldAsName {
    if let Some(val) = l.token_value(t) {
        match val {
            TokenValue::Str(s) => {
                return FieldAsName {
                    name: s.clone(),
                    raw_name: None,
                };
            }
            TokenValue::RawBytes(b) => {
                return FieldAsName {
                    name: crate::go_utf8_replace_per_byte(b),
                    raw_name: Some(b.clone()),
                };
            }
            TokenValue::InvalidError(_) | TokenValue::LexError(_) => {}
        }
    }
    FieldAsName {
        name: tok_text(l, t),
        raw_name: None,
    }
}

/// ASCII-only token slice (`intLit`, `floatLit`, `decLit`, `hexLit`, `bitLit`, `underscoreCS`).
#[inline]
pub fn tok_ascii<'a, L: SrcText + ?Sized>(l: &'a L, t: &Tok) -> &'a str {
    std::str::from_utf8(l.src_bytes(tok_span(t))).unwrap_or("")
}

/// The text of a `decLit` token's value: the value `toDecimal` replaced the literal with
/// (`mysql.DefaultDecimal` when the literal overflows `MyDecimal`, see the lexer's
/// `push_dec_lit`), otherwise the literal as written.
// glue: lval.item of a decLit token (the Rust AST keeps the decimal as text)
#[inline]
pub fn tok_decimal<'a, L: SrcText + ?Sized>(l: &'a L, t: &Tok) -> &'a str {
    match l.token_value(t) {
        Some(TokenValue::Str(s)) => s,
        _ => tok_ascii(l, t),
    }
}

/// Extract the trailing contiguous run of ASCII digits from `bytes` (ignoring trailing ASCII
/// whitespace and any earlier comments that may contain non-UTF-8 bytes).
pub fn trailing_ascii_digits(bytes: &[u8]) -> &str {
    let end = trim_ascii_end_len(bytes);
    let mut start = end;
    while start > 0 && bytes[start - 1].is_ascii_digit() {
        start -= 1;
    }
    std::str::from_utf8(&bytes[start..end]).unwrap_or("")
}

/// Length of `bytes` after trimming trailing ASCII whitespace (including `\x0b`, matching Go's
/// `unicode.IsSpace` for ASCII).
#[inline]
pub fn trim_ascii_end_len(bytes: &[u8]) -> usize {
    let mut end = bytes.len();
    while end > 0 && (bytes[end - 1].is_ascii_whitespace() || bytes[end - 1] == 0x0b) {
        end -= 1;
    }
    end
}

/// Length of `bytes` after trimming trailing Unicode whitespace matching Go's `strings.TrimSpace`
/// (`utf8.DecodeLastRuneInString` + `unicode.IsSpace`, stopping on any 4-byte rune, non-space
/// rune, or invalid UTF-8 tail).
#[inline]
pub fn trim_go_space_end_len(bytes: &[u8]) -> usize {
    let mut end = bytes.len();
    while end > 0 {
        let b = bytes[end - 1];
        if b < 0x80 {
            if b.is_ascii_whitespace() || b == 0x0b {
                end -= 1;
                continue;
            }
            break;
        }
        // Non-ASCII `unicode.IsSpace` code points are 2-byte (U+0085, U+00A0) or 3-byte
        // (U+1680, U+2000..=U+200A, U+2028, U+2029, U+202F, U+205F, U+3000) UTF-8 scalars.
        // 4-byte runes (e.g. U+1F600) and invalid UTF-8 tails stop the loop immediately,
        // matching Go's `utf8.DecodeLastRuneInString` `RuneError` path.
        let lo = end.saturating_sub(4);
        let mut trimmed = false;
        for back in 2..=(end - lo) {
            if let Ok(s) = std::str::from_utf8(&bytes[end - back..end]) {
                let mut chars = s.chars();
                if let (Some(ch), None) = (chars.next(), chars.next())
                    && ch.is_whitespace()
                {
                    end -= back;
                    trimmed = true;
                }
                break;
            }
        }
        if !trimmed {
            break;
        }
    }
    end
}

/// Number of leading bytes in `bytes` matched by Go's `strings.TrimSpace`
/// (`utf8.DecodeRuneInString` + `unicode.IsSpace`, stopping on any 4-byte rune, non-space
/// rune, or invalid UTF-8 head).
#[inline]
pub fn trim_go_space_start_len(bytes: &[u8]) -> usize {
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b < 0x80 {
            if b.is_ascii_whitespace() || b == 0x0b {
                i += 1;
                continue;
            }
            break;
        }
        // Non-ASCII `unicode.IsSpace` code points are 2-byte (U+0085, U+00A0) or 3-byte
        // (U+1680, U+2000..=U+200A, U+2028, U+2029, U+202F, U+205F, U+3000) UTF-8 scalars.
        // 4-byte runes (e.g. U+1F600) and invalid UTF-8 heads stop the loop immediately,
        // matching Go's `utf8.DecodeRuneInString` `RuneError` path.
        let max_len = (bytes.len() - i).min(4);
        let mut trimmed = false;
        for len in 2..=max_len {
            if let Ok(s) = std::str::from_utf8(&bytes[i..i + len]) {
                let mut chars = s.chars();
                if let (Some(ch), None) = (chars.next(), chars.next())
                    && ch.is_whitespace()
                {
                    i += len;
                    trimmed = true;
                }
                break;
            }
        }
        if !trimmed {
            break;
        }
    }
    i
}

pub fn tok_span(t: &Tok) -> Span {
    Span::new(t.start, t.end)
}

/// Builds a [`crate::ast::Stmt::Prepare`] from `PREPARE Identifier FROM PrepareSQL` (`parser.y:9154`).
pub fn make_prepare_stmt(name: String, sql: crate::ast::Expr) -> crate::ast::Stmt {
    let mut sql_text = String::new();
    let mut sql_var = None;
    match sql {
        crate::ast::Expr::Variable(v) => sql_var = Some(v),
        crate::ast::Expr::Value(v) => {
            if let Datum::Str(s) = v.datum {
                sql_text = s;
            }
        }
        _ => {}
    }
    crate::ast::Stmt::Prepare(Box::new(crate::ast::PrepareStmt {
        name,
        sql_text,
        sql_var,
    }))
}

// --- Placeholders read by the vector-index checks ------------------------------------------------
//
// The `CreateIndexStmt` and `ConstraintVectorIndex` actions port only their vector-index checks
// (`pkg/parser/parser.y:4256-4296`, `12509-12545`); the rules they read (`IndexKeyTypeOpt`,
// `IndexType`, `IndexTypeName`, `IndexOptionList`, `IndexOption`, `IndexNameAndTypeOpt`,
// `IndexPartSpecificationList`, `IndexPartSpecification`) are still placeholders. These helpers
// read from those placeholders the values the Go actions would have built. They match placeholder
// labels (`"<Rule>#<alternative>"`), so a regeneration that renumbers an alternative or ports
// one of these rules breaks them; the vector-index tests in `tests/vector_index_checks.rs` and
// the corpus acceptance test then fail.

/// The `model.IndexType` a placeholder stands for, as far as the vector-index checks compare it:
/// `IndexTypeInvalid` (no type given), `IndexTypeHNSW`, or any other type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhIndexType {
    Invalid,
    Hnsw,
    Other,
}

/// The placeholder [`Node`] of a rule typed `Item` (its value is the node itself).
// glue: reads the placeholder of an unported grammar action
fn ph_item_node(item: &Item) -> &Node {
    item.downcast_ref::<Node>()
        .unwrap_or_else(|| panic!("grammar shape changed: expected a placeholder node"))
}

/// Child `i` of a placeholder node, of type `T`.
// glue: reads the placeholder of an unported grammar action
fn ph_child<T: 'static>(n: &Node, i: usize) -> &T {
    n.children
        .get(i)
        .and_then(|c| c.downcast_ref::<T>())
        .unwrap_or_else(|| {
            panic!(
                "grammar shape changed: child {i} of {} is not a {}",
                n.kind,
                std::any::type_name::<T>()
            )
        })
}

/// The placeholder node a generated stub type wraps (every unported action yields one).
// glue: reads the placeholder of an unported grammar action
fn ph_stub_node<'a>(node: &'a Option<Box<Node>>, rule: &str) -> &'a Node {
    node.as_deref()
        .unwrap_or_else(|| panic!("grammar shape changed: {rule} holds no placeholder"))
}

/// `IndexTypeName` (`parser.y:6753-6773`): `"HNSW"` (alternative 4) is `model.IndexTypeHNSW`;
/// `BTREE`, `HASH`, `RTREE` and `HYPO` are other types, never `IndexTypeInvalid`.
// glue: reads the placeholder of an unported grammar action
fn ph_index_type_name(item: &Item) -> PhIndexType {
    match ph_item_node(item).kind {
        "IndexTypeName#4" => PhIndexType::Hnsw,
        "IndexTypeName#0" | "IndexTypeName#1" | "IndexTypeName#2" | "IndexTypeName#3" => {
            PhIndexType::Other
        }
        k => panic!("grammar shape changed: unexpected IndexTypeName placeholder {k}"),
    }
}

/// `IndexType` (`parser.y:6743-6751`): `USING IndexTypeName` or `TYPE IndexTypeName`, `$$ = $2`.
// glue: reads the placeholder of an unported grammar action
pub fn ph_index_type(t: &crate::gen_types::IndexType) -> PhIndexType {
    let n = ph_stub_node(&t.0, "IndexType");
    match n.kind {
        "IndexType#0" | "IndexType#1" => ph_index_type_name(ph_child::<Item>(n, 0)),
        k => panic!("grammar shape changed: unexpected IndexType placeholder {k}"),
    }
}

/// `IndexKeyTypeOpt` (`parser.y:4371-4390`): `"VECTOR"` (alternative 4) is
/// `ast.IndexKeyTypeVector`.
// glue: reads the placeholder of an unported grammar action
pub fn ph_index_key_type_is_vector(k: &crate::gen_types::IndexKeyType) -> bool {
    match ph_stub_node(&k.0, "IndexKeyTypeOpt").kind {
        "IndexKeyTypeOpt#4" => true,
        "IndexKeyTypeOpt#0" | "IndexKeyTypeOpt#1" | "IndexKeyTypeOpt#2" | "IndexKeyTypeOpt#3" => {
            false
        }
        k => panic!("grammar shape changed: unexpected IndexKeyTypeOpt placeholder {k}"),
    }
}

/// The `Tp` of the `*ast.IndexOption` that `IndexOptionList` (`parser.y:6613-6644`) builds:
/// `nil` (no options) gives `IndexTypeInvalid`. Every `IndexOption` (`parser.y:6646-6702`) sets
/// one field, and the merge copies `opt2.Tp` only from an `IndexType` option (its `Tp` is never
/// 0), so the result is the type of the last `IndexType` option, or `IndexTypeInvalid`.
// glue: reads the placeholder of an unported grammar action
pub fn ph_index_option_list_type(list: Option<&crate::gen_types::IndexOption>) -> PhIndexType {
    let Some(opt) = list else {
        return PhIndexType::Invalid;
    };
    let n = ph_stub_node(&opt.0, "IndexOptionList");
    match n.kind {
        // IndexOptionList IndexOption: opt2.Tp != 0 replaces opt1.Tp.
        "IndexOptionList#1" => {
            let last = ph_index_option_type(ph_child::<Box<crate::gen_types::IndexOption>>(n, 1));
            if last != PhIndexType::Invalid {
                return last;
            }
            ph_index_option_list_type(
                ph_child::<Option<Box<crate::gen_types::IndexOption>>>(n, 0).as_deref(),
            )
        }
        k => panic!("grammar shape changed: unexpected IndexOptionList placeholder {k}"),
    }
}

/// The `Tp` of one `IndexOption` (`parser.y:6646-6702`): only `IndexType` (alternative 1) sets it.
// glue: reads the placeholder of an unported grammar action
fn ph_index_option_type(opt: &crate::gen_types::IndexOption) -> PhIndexType {
    let n = ph_stub_node(&opt.0, "IndexOption");
    match n.kind {
        "IndexOption#1" => ph_index_type(ph_child::<crate::gen_types::IndexType>(n, 0)),
        "IndexOption#0" | "IndexOption#2" | "IndexOption#3" | "IndexOption#4" | "IndexOption#5"
        | "IndexOption#6" | "IndexOption#7" | "IndexOption#8" => PhIndexType::Invalid,
        k => panic!("grammar shape changed: unexpected IndexOption placeholder {k}"),
    }
}

/// The index type of `IndexNameAndTypeOpt` (`parser.y:6723-6735`), the second element of its
/// `[]interface{}{name, type}`: `nil` for a bare `IndexName`.
// glue: reads the placeholder of an unported grammar action
pub fn ph_index_name_and_type_opt_type(item: &Item) -> Option<PhIndexType> {
    let n = ph_item_node(item);
    match n.kind {
        "IndexNameAndTypeOpt#0" => None,
        "IndexNameAndTypeOpt#1" | "IndexNameAndTypeOpt#2" => {
            Some(ph_index_type_name(ph_child::<Item>(n, 1)))
        }
        k => panic!("grammar shape changed: unexpected IndexNameAndTypeOpt placeholder {k}"),
    }
}

/// For each `*ast.IndexPartSpecification` of `IndexPartSpecificationList` (`parser.y:4318-4336`),
/// in order, whether its `Expr` is set: `'(' Expression ')' OptOrder` (alternative 1) sets it,
/// `ColumnName OptFieldLen OptOrder` does not.
// glue: reads the placeholder of an unported grammar action
pub fn ph_index_part_has_expr(list: &[crate::gen_types::IndexPartSpecification]) -> Vec<bool> {
    let mut out = Vec::new();
    for part in list {
        ph_index_parts_into(
            ph_stub_node(&part.0, "IndexPartSpecificationList"),
            &mut out,
        );
    }
    out
}

// glue: reads the placeholder of an unported grammar action
fn ph_index_parts_into(n: &Node, out: &mut Vec<bool>) {
    use crate::gen_types::IndexPartSpecification;
    match n.kind {
        "IndexPartSpecificationList#0" => {
            out.push(ph_index_part_spec_has_expr(ph_child::<
                Box<IndexPartSpecification>,
            >(n, 0)));
        }
        "IndexPartSpecificationList#1" => {
            for part in ph_child::<Vec<IndexPartSpecification>>(n, 0) {
                ph_index_parts_into(ph_stub_node(&part.0, "IndexPartSpecificationList"), out);
            }
            out.push(ph_index_part_spec_has_expr(ph_child::<
                Box<IndexPartSpecification>,
            >(n, 1)));
        }
        k => panic!("grammar shape changed: unexpected IndexPartSpecificationList placeholder {k}"),
    }
}

// glue: reads the placeholder of an unported grammar action
fn ph_index_part_spec_has_expr(part: &crate::gen_types::IndexPartSpecification) -> bool {
    match ph_stub_node(&part.0, "IndexPartSpecification").kind {
        "IndexPartSpecification#1" => true,
        "IndexPartSpecification#0" => false,
        k => panic!("grammar shape changed: unexpected IndexPartSpecification placeholder {k}"),
    }
}
