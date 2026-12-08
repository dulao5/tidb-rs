//! go-file: pkg/planner/core/resolve/resolve.go
//!
//! Package resolve is used for semantic resolve of the AST tree.
//! semantic resolve is mostly done by 'core.preprocessor', in tableListExtractor
//! and updatableTableListResolver we also do some resolve for aliases.
//!
//! Mapping: Go keys the table names by the `*ast.TableName` pointer; here by the address of
//! the AST node (the nodes are boxed and stay in place while the statement is planned). The
//! `*Context` shared by the `NodeW`s of one statement is an `Arc<Mutex<Context>>` (`M-LOCK`;
//! only the planning task touches it).

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;
use tidb_model::{DBInfo, TableInfo};
use tidb_parser::ast::{CommonTableExpression, Stmt, TableName};
use tidb_parser::gocharset::encoding::Encoding;

/// The identity of an AST table name (Go: the `*ast.TableName` pointer).
pub type TableNameKey = usize;

/// The key of `tn`.
// glue: pointer identity of an AST node
pub fn table_name_key(tn: &TableName) -> TableNameKey {
    tn as *const TableName as usize
}

/// TableNameW is a wrapper around ast.TableName to store more information.
#[derive(Clone, Debug)]
pub struct TableNameW {
    /// The embedded `*ast.TableName`, by identity.
    pub table_name: TableNameKey,
    /// DBInfo (Go: nil when `SchemaByTable` finds no database).
    pub db_info: Option<Arc<DBInfo>>,
    /// TableInfo.
    pub table_info: Arc<TableInfo>,
}

/// The shared resolve context of a statement.
pub type ContextRef = Arc<Mutex<Context>>;

/// NodeW is a wrapper around ast.Node to store resolve context.
///
/// It also carries the SQL text the node was parsed from: a Go AST node keeps its own text
/// (`ast.Node.Text()`, for example the text of a select field, which names an expression
/// column), the Rust AST keeps byte spans into the statement's text. The text is empty
/// until the creator sets it ([`NodeW::set_text`]).
pub struct NodeW<'a> {
    /// Node.
    pub node: &'a mut Stmt,
    resolve_ctx: ContextRef,
    raw_sql: &'a [u8],
    client_enc: Encoding,
}

/// NewNodeW creates a NodeW.
// go: NewNodeW L1
pub fn new_node_w(node: &mut Stmt) -> NodeW<'_> {
    NodeW {
        node,
        resolve_ctx: Arc::new(Mutex::new(new_context())),
        raw_sql: b"",
        client_enc: Encoding::UTF8,
    }
}

/// NewNodeWWithCtx creates a NodeW with the given Context.
// go: NewNodeWWithCtx L1
pub fn new_node_w_with_ctx(node: &mut Stmt, resolve_ctx: ContextRef) -> NodeW<'_> {
    NodeW {
        node,
        resolve_ctx,
        raw_sql: b"",
        client_enc: Encoding::UTF8,
    }
}

impl<'a> NodeW<'a> {
    /// CloneWithNewNode creates a new NodeW with the given ast.Node.
    ///
    /// The new node's text is empty: Go's new node carries its own text, which the Rust
    /// node does not know; the caller sets it.
    // go: NodeW.CloneWithNewNode L1
    pub fn clone_with_new_node<'b>(&self, new_node: &'b mut Stmt) -> NodeW<'b> {
        NodeW {
            node: new_node,
            resolve_ctx: Arc::clone(&self.resolve_ctx),
            raw_sql: b"",
            client_enc: self.client_enc,
        }
    }

    /// GetResolveContext returns the Context of the NodeW.
    // go: NodeW.GetResolveContext L1
    pub fn get_resolve_context(&self) -> ContextRef {
        Arc::clone(&self.resolve_ctx)
    }

    /// The raw SQL bytes the node's spans point into (Go: `Node.OriginalText()`).
    // glue: ast.Node.OriginalText (the Rust AST keeps byte spans into the statement's raw bytes)
    pub fn raw_sql(&self) -> &'a [u8] {
        self.raw_sql
    }

    /// The parse/prepare-time `character_set_client` encoding used to lazily decode `Span`s
    /// (Go: `node.enc` bound by `node.SetText(s.client, ...)`).
    // glue: ast.node.enc
    pub fn client_enc(&self) -> Encoding {
        self.client_enc
    }

    /// Sets the raw SQL bytes and parse/prepare-time `character_set_client` encoding.
    // glue: ast.Node.SetText(enc, raw)
    pub fn set_raw_sql(&mut self, raw_sql: &'a [u8], client_enc: Encoding) {
        self.raw_sql = raw_sql;
        self.client_enc = client_enc;
    }

    /// Sets the UTF-8 SQL text the node was parsed from (convenience wrapper for UTF-8 callers).
    // glue: ast.Node.SetText (UTF-8 convenience)
    pub fn set_text(&mut self, text: &'a str) {
        self.raw_sql = text.as_bytes();
        self.client_enc = Encoding::UTF8;
    }
}

/// Context is used to store the context and result of resolving AST tree.
#[derive(Debug, Default)]
pub struct Context {
    table_names: HashMap<TableNameKey, TableNameW>,
    /// `CommonTableExpression.ConsumerCount` side table populated by `preprocess` (D09.5).
    cte_consumer_count: HashMap<usize, isize>,
}

/// NewContext creates a Context.
// go: NewContext L1
pub fn new_context() -> Context {
    Context {
        table_names: HashMap::new(),
        cte_consumer_count: HashMap::new(),
    }
}

impl Context {
    /// AddTableName adds the AST table name and its corresponding TableNameW to the Context.
    // go: Context.AddTableName L1
    pub fn add_table_name(&mut self, table_name_w: TableNameW) {
        self.table_names
            .insert(table_name_w.table_name, table_name_w);
    }

    /// GetTableName returns the TableNameW of the AST table name.
    /// the TableNameW should have been added to the Context in pre-process phase before
    /// calling this function, if it doesn't exist, pre-process should have returned error,
    /// so we don't check nil-ness in most cases.
    // go: Context.GetTableName L1
    pub fn get_table_name(&self, table_name: &TableName) -> Option<&TableNameW> {
        self.table_names.get(&table_name_key(table_name))
    }

    /// GetTableNames returns the inner map contain all TableNameW in the Context in pre-process phase.
    // go: Context.GetTableNames L1
    pub fn get_table_names(&self) -> &HashMap<TableNameKey, TableNameW> {
        &self.table_names
    }

    /// Stores the `CommonTableExpression.ConsumerCount` map computed by `preprocess`.
    // glue: ast.CommonTableExpression.ConsumerCount side table (D09.5)
    pub fn set_cte_consumer_counts(&mut self, counts: HashMap<usize, isize>) {
        self.cte_consumer_count = counts;
    }

    /// Returns `cte.ConsumerCount` recorded by `preprocess` (0 when absent, e.g. inside a view).
    // glue: ast.CommonTableExpression.ConsumerCount lookup (D09.5)
    pub fn cte_consumer_count(&self, cte: &CommonTableExpression) -> isize {
        self.cte_consumer_count
            .get(&(cte as *const CommonTableExpression as usize))
            .copied()
            .unwrap_or(0)
    }
}
