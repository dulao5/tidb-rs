//! go-file: pkg/executor/show_slow_queries.go
//!
//! `ShowSlowExec` (`ADMIN SHOW SLOW TOP [INTERNAL | ALL] N` / `ADMIN SHOW SLOW RECENT N`,
//! `D14.2 O-4a`).

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::mysql;
use tidb_chunk::Chunk;
use tidb_parser::ast::ShowSlow;
use tidb_sessionctx::context::{DomainAccessor, SlowQueryInfo};
use tidb_types::fsp::MaxFsp;
use tidb_types::time::{Duration as MysqlDuration, from_go_time, new_time};

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};

/// ShowSlowExec represents the executor of showing the slow queries.
/// It is built from the `admin show slow` statement:
///
///   admin show slow top [internal | all] N
///   admin show slow recent N
pub struct ShowSlowExec {
    pub base: BaseExecutorV2,
    pub show_slow: ShowSlow,
    domain_accessor: Option<Arc<dyn DomainAccessor>>,
    result: Vec<SlowQueryInfo>,
    cursor: usize,
}

impl ShowSlowExec {
    // glue: Go composite literal &ShowSlowExec{...}
    pub fn new(
        base: BaseExecutorV2,
        show_slow: ShowSlow,
        domain_accessor: Option<Arc<dyn DomainAccessor>>,
    ) -> Self {
        Self {
            base,
            show_slow,
            domain_accessor,
            result: Vec::new(),
            cursor: 0,
        }
    }
}

#[async_trait]
impl Executor for ShowSlowExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.ShowSlowExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Open implements the Executor Open interface.
    // go: ShowSlowExec.Open L1
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.base.open(ctx).await?;
        self.result = self
            .domain_accessor
            .as_ref()
            .map(|dom| dom.show_slow_query(&self.show_slow))
            .unwrap_or_default();
        self.cursor = 0;
        Ok(())
    }

    /// Next implements the Executor Next interface.
    // go: ShowSlowExec.Next L1
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        if self.cursor >= self.result.len() {
            return Ok(());
        }

        let max_chunk_size = self.base.alloc.max_chunk_size().max(0) as usize;
        while self.cursor < self.result.len() && req.num_rows() < max_chunk_size {
            let slow = &self.result[self.cursor];
            req.append_string(0, slow.sql.as_bytes());
            req.append_time(
                1,
                new_time(from_go_time(&slow.start), mysql::TypeTimestamp, MaxFsp),
            );
            req.append_duration(
                2,
                MysqlDuration {
                    duration: slow.duration,
                    fsp: MaxFsp,
                },
            );
            req.append_string(3, slow.detail.string().as_bytes());
            if slow.succ {
                req.append_int64(4, 1);
            } else {
                req.append_int64(4, 0);
            }
            req.append_uint64(5, slow.conn_id);
            req.append_uint64(6, slow.txn_ts);
            req.append_string(7, slow.user.as_bytes());
            req.append_string(8, slow.db.as_bytes());
            req.append_string(9, slow.table_ids.as_bytes());
            req.append_string(10, slow.index_names.as_bytes());
            if slow.internal {
                req.append_int64(11, 1);
            } else {
                req.append_int64(11, 0);
            }
            req.append_string(12, slow.digest.as_bytes());
            req.append_string(13, slow.sess_alias.as_bytes());
            self.cursor += 1;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::gostd::time as gotime;
    use tidb_parser::ast::{ShowSlowKind, ShowSlowType};
    use tidb_planner::core::planbuilder::build_show_slow_schema;
    use tidb_sessionctx::context::{LatestTableByNameLookup, LatestTableLookup};
    use tidb_sessionctx::variable::session::SessionVars;

    struct StaticSlowDomain(Vec<SlowQueryInfo>);

    impl DomainAccessor for StaticSlowDomain {
        fn latest_schema_version(&self) -> Option<i64> {
            None
        }
        fn latest_table_by_id_resident(&self, _: i64) -> LatestTableLookup {
            LatestTableLookup::NotFound
        }
        fn latest_table_by_name_resident(
            &self,
            _: &tidb_parser::model::CIStr,
            _: &tidb_parser::model::CIStr,
        ) -> LatestTableByNameLookup {
            LatestTableByNameLookup::NotFound
        }
        fn show_slow_query(&self, _: &ShowSlow) -> Vec<SlowQueryInfo> {
            self.0.clone()
        }
    }

    struct NoGlobals;

    impl tidb_sessionctx::variable::session::GlobalVarAccessor for NoGlobals {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn show_slow_exec_emits_all_14_columns_and_paginates() {
        let (schema, _) = build_show_slow_schema();
        let mut vars = SessionVars::new(Box::new(NoGlobals));
        vars.max_chunk_size = 1;
        let killer = Arc::new(tidb_memory::sqlkiller::SqlKiller::new());
        let base = crate::internal::exec::executor::new_base_executor_v2(
            &vars,
            &killer,
            Some(schema.clone_schema()),
            1,
            Vec::new(),
        );
        let rows = vec![
            SlowQueryInfo {
                sql: "select 1".to_owned(),
                start: gotime::unix(1_700_000_000, 123_456_000).in_loc(&gotime::utc()),
                duration: 250 * gotime::MILLISECOND,
                detail: Default::default(),
                conn_id: 42,
                sess_alias: "app1".to_owned(),
                txn_ts: 987_654_321,
                user: "root@%".to_owned(),
                db: "test".to_owned(),
                table_ids: "[10,20]".to_owned(),
                index_names: "t:idx".to_owned(),
                digest: "abcd".to_owned(),
                internal: false,
                succ: true,
            },
            SlowQueryInfo {
                sql: "select 2".to_owned(),
                start: gotime::unix(1_700_000_010, 0).in_loc(&gotime::utc()),
                duration: 500 * gotime::MILLISECOND,
                detail: Default::default(),
                conn_id: 7,
                sess_alias: String::new(),
                txn_ts: 0,
                user: String::new(),
                db: String::new(),
                table_ids: String::new(),
                index_names: String::new(),
                digest: "ef01".to_owned(),
                internal: true,
                succ: false,
            },
        ];
        let mut exec = ShowSlowExec::new(
            base,
            ShowSlow {
                tp: ShowSlowType::ShowSlowRecent,
                count: 5,
                kind: ShowSlowKind::ShowSlowKindDefault,
            },
            Some(Arc::new(StaticSlowDomain(rows))),
        );
        let ctx = ExecCtx::new(Arc::new(tidb_sessionctx::stmtctx::new_stmt_ctx()));
        exec.open(&ctx).await.unwrap();

        let mut chk = crate::internal::exec::executor::new_first_chunk(&exec);

        exec.next(&ctx, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 1);
        let r0 = chk.get_row(0);
        assert_eq!(r0.get_string(0), b"select 1");
        assert_eq!(r0.get_time(1).string(), b"2023-11-14 22:13:20.123456");
        assert_eq!(r0.get_duration(2, 6).string(), b"00:00:00.250000");
        assert_eq!(r0.get_string(3), b"");
        assert_eq!(r0.get_int64(4), 1);
        assert_eq!(r0.get_uint64(5), 42);
        assert_eq!(r0.get_uint64(6), 987_654_321);
        assert_eq!(r0.get_string(7), b"root@%");
        assert_eq!(r0.get_string(8), b"test");
        assert_eq!(r0.get_string(9), b"[10,20]");
        assert_eq!(r0.get_string(10), b"t:idx");
        assert_eq!(r0.get_int64(11), 0);
        assert_eq!(r0.get_string(12), b"abcd");
        assert_eq!(r0.get_string(13), b"app1");

        exec.next(&ctx, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 1);
        let r1 = chk.get_row(0);
        assert_eq!(r1.get_string(0), b"select 2");
        assert_eq!(r1.get_int64(4), 0);
        assert_eq!(r1.get_int64(11), 1);
        assert_eq!(r1.get_string(12), b"ef01");

        exec.next(&ctx, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 0);
    }
}
