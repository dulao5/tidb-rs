//! go-file: pkg/planner/core/rule/rule_build_key_info.go
//!
//! `BuildKeySolver` (block D09.13): populates `Schema.Keys`, `Schema.UniqueKeys`, and
//! `maxOneRow` bottom-up across the logical plan tree.

use tidb_base::Error;

use crate::arena::PlanId;
use crate::base::LogicalOptRule;
use crate::planctx::PlanCtx;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// BuildKeySolver is used to build key info for logical plan.
#[derive(Clone, Copy, Debug, Default)]
pub struct BuildKeySolver;

impl LogicalOptRule for BuildKeySolver {
    /// Name implements base.LogicalOptRule.<0th> interface.
    // go: BuildKeySolver.Name L1
    fn name(&self) -> &'static str {
        "build_keys"
    }

    /// Optimize implements base.LogicalOptRule.<1st> interface.
    // go: BuildKeySolver.Optimize L1
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        p: PlanId,
        _opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        build_key_info(ctx, p)?;
        Ok((p, plan_changed))
    }
}

/// buildKeyInfo recursively calls base.LogicalPlan's BuildKeyInfo method.
///
/// L2: returns `Result<(), Error>` so `DataSource::build_key_info` can propagate `N0`
/// synchronous `InfoSchemaV2` SIEVE cache misses (`ErrLatestTableNotResident`) and
/// incompatible-metadata / boundary errors to `tidb-session` for async warm-up and retry.
// go: buildKeyInfo L2 [M-PLAN] (returns Result to propagate ErrLatestTableNotResident from DataSource.BuildKeyInfo)
pub fn build_key_info(ctx: &mut PlanCtx<'_>, lp: PlanId) -> Result<(), Error> {
    let children = ctx.arena.get(lp).children().to_vec();
    for child in children {
        build_key_info(ctx, child)?;
    }
    crate::base::build_key_info(ctx, lp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tidb_base::mysql::{self, PriKeyFlag};
    use tidb_expression::{Column, new_schema};
    use tidb_model::{ColumnInfo, StatePublic, TableInfo};
    use tidb_parser::model::CIStr;
    use tidb_parser::types::FieldType;
    use tidb_sessionctx::context::{DomainAccessor, LatestTableByNameLookup, LatestTableLookup};
    use tidb_sessionctx::exprstatic::new_expr_context;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

    use crate::logicalop::DataSource;
    use crate::util::domainmisc::is_latest_table_not_resident;

    struct DummyGlobals;
    impl GlobalVarAccessor for DummyGlobals {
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

    struct NotResidentDomain {
        ver: i64,
        table_id: i64,
    }

    impl DomainAccessor for NotResidentDomain {
        fn latest_schema_version(&self) -> Option<i64> {
            Some(self.ver)
        }
        fn latest_table_by_id_resident(&self, table_id: i64) -> LatestTableLookup {
            LatestTableLookup::NotResident {
                table_id: if table_id == self.table_id {
                    self.table_id
                } else {
                    table_id
                },
                schema_version: self.ver,
            }
        }
        fn latest_table_by_name_resident(&self, _: &CIStr, _: &CIStr) -> LatestTableByNameLookup {
            LatestTableByNameLookup::NotFound
        }
    }

    #[test]
    fn build_key_solver_propagates_latest_table_not_resident_under_rc() {
        let mut vars = SessionVars::new(Box::new(DummyGlobals));
        vars.connection_id = 42;
        vars.set_system_var("tx_isolation", "READ-COMMITTED")
            .expect("set tx_isolation");
        let expr_ctx = new_expr_context(vec![]);
        let mut ctx = PlanCtx::new(&mut vars, expr_ctx);
        ctx.domain_accessor = Some(Arc::new(NotResidentDomain {
            ver: 9,
            table_id: 77,
        }));

        let mut pk_ft = FieldType::new(mysql::TypeLong);
        pk_ft.add_flag(PriKeyFlag);
        let col_info = Arc::new(ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: pk_ft.clone(),
            state: StatePublic,
            ..ColumnInfo::default()
        });
        let tbl = Arc::new(TableInfo {
            id: 77,
            name: CIStr::new("t_pk_only"),
            pk_is_handle: true,
            columns: Some(vec![Arc::clone(&col_info)]),
            state: StatePublic,
            ..TableInfo::default()
        });
        let col_expr = Arc::new(Column {
            id: 1,
            unique_id: 1,
            ret_type: Arc::new(pk_ft),
            ..Column::default()
        });
        let ds_schema = new_schema(vec![col_expr]);
        let ds_id = ctx.arena.alloc(Box::new(DataSource::init(
            &ctx,
            tbl,
            CIStr::new("test"),
            vec![col_info],
            ds_schema,
            0,
        )));

        let opt = LogicalOptimizeOp::default();
        let err = BuildKeySolver
            .optimize(&mut ctx, ds_id, &opt)
            .expect_err("SIEVE cache miss must propagate to session warm-up retry");
        assert_eq!(is_latest_table_not_resident(&err), Some(77));

        // Without a DomainAccessor (mock/govec context), BuildKeySolver returns Ok(())
        // matching Go's `if err != nil { return }`.
        ctx.domain_accessor = None;
        BuildKeySolver
            .optimize(&mut ctx, ds_id, &opt)
            .expect("mock context without domain returns Ok");
    }
}
