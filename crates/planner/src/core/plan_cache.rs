//! go-file: pkg/planner/core/plan_cache.go
//! go-file: pkg/planner/core/plan_cache_param.go
//!
//! The entry of the plan cache for EXECUTE (block D13.1): the parameters, the schema check
//! before every execution, the cache key, the lookup in the instance-level plan cache and
//! the rebuild of a hit, and `generateNewPlan`, which calls the optimizer and puts the plan
//! into the cache. The cache is the plan-cache exception A3
//! (`specs/exceptions/A3-plan-cache/spec.md`, first stage): only the instance-level cache
//! exists, the cached plan is shared without a clone, and a hit copies only the nodes whose
//! ranges change.
//!
//! `OptimizeAstNode` is a package variable in Go (set by `pkg/planner` at init); here it is
//! the `optimize_ast_node` argument, `crate::optimize::optimize_ast_node` in production.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::contextutil::{SessionNonPrepared, SessionPrepared};
use tidb_base::dbterror::plannererrors::{ErrSchemaChanged, ErrWrongParamCount};
use tidb_base::gofmt::Arg;
use tidb_parser::ast::Stmt;
use tidb_sessionctx::variable::session::SessionVars;
use tidb_types::datum::Datum;
use tidb_types::field_name::NameSlice;

use tidb_parser::types::FieldType;

use crate::PhysicalPlanRef;
use crate::core::plan_cache_instance::InstancePlanCacheImpl;
use crate::core::plan_cache_rebuild::rebuild_plan4_cached_plan;
use crate::core::plan_cache_utils::{
    InfoSchemaLookup, PlanCacheKeyEnv, PlanCacheStmt, PlanCacheValue, new_plan_cache_key,
    new_plan_cache_value, parse_param_types_into,
};
use crate::core::plan_cacheable_checker::is_plan_cacheable;
use crate::core::preprocess::{
    InfoSchemaHandle, PreprocessOpt, PreprocessorReturn, in_prepare, preprocess,
    try_lock_mdl_and_update_schema_if_necessary, with_domain_info_schema, with_preprocessor_return,
    with_stale_read_inputs,
};
use crate::core::resolve::{NodeW, new_node_w, new_node_w_with_ctx};
use crate::planctx::PlanCtx;
use crate::planctx::SessionPlanCtx;

/// The stale read inputs of the plan cache's second `Preprocess` of a prepared statement
/// (`planCachePreprocess` step 4, D05.4 stale read spec §2.7). Whether it runs is decided while
/// planning (synchronously), so the session cannot evaluate its inputs beforehand: when the
/// processor needs one, step 4 records that it ran (`forced`) and stops with
/// [`err_plan_cache_needs_stale_read_inputs`]; the session evaluates the inputs over the
/// prepared statement's AST (the nodes this `Preprocess` walks) and compiles the statement
/// again, and step 4 runs with them. The first compile's step 3 already brought the statement
/// up to date, so the second one would not see the schema change again: `forced` keeps Go's
/// decision. Every later compile of the statement (the session's other compile retries) runs
/// step 4 again with a copy of the same inputs.
#[derive(Default)]
pub struct PlanCacheStaleRead {
    /// Step 4 ran in an earlier compile of this statement.
    pub forced: bool,
    /// Prepared `BEGIN` / `START TRANSACTION ... AS OF` stale-read ts has been prefetched.
    pub begin_prefetched: bool,
    /// The inputs the session evaluated (`None` before); each step 4 run takes a copy.
    pub inputs: Option<tidb_sessiontxn::staleread::StaleReadInputs>,
}

/// The session's [`PlanCacheStaleRead`] of the statement being compiled.
pub type PlanCacheStaleReadRef = Arc<parking_lot::Mutex<PlanCacheStaleRead>>;

/// The message of [`err_plan_cache_needs_stale_read_inputs`].
const NEEDS_STALE_READ_INPUTS: &str =
    "stale read: the prepared statement's preprocess needs its prefetched inputs";

/// Asks the session to evaluate the stale read inputs of step 4's `Preprocess` and compile
/// again ([`PlanCacheStaleRead`]); an internal error for a caller that does not.
// glue: D05.4 stale read spec §2.7 (the plan cache's Preprocess asks for its inputs)
pub fn err_plan_cache_needs_stale_read_inputs() -> Error {
    tidb_base::dbterror::plannererrors::ErrInternal.gen_with_stack(NEEDS_STALE_READ_INPUTS, vec![])
}

/// Whether `err` is [`err_plan_cache_needs_stale_read_inputs`].
// glue: D05.4 stale read spec §2.7
pub fn is_plan_cache_needs_stale_read_inputs(err: &Error) -> bool {
    tidb_base::dbterror::plannererrors::ErrInternal.equal(err)
        && err.get_msg() == NEEDS_STALE_READ_INPUTS.as_bytes()
}

/// Go's `OptimizeAstNode` function variable (see the module doc).
pub type OptimizeAstNodeFn<'f> = &'f mut dyn FnMut(
    &mut SessionVars,
    &mut NodeW<'_>,
    &dyn InfoSchemaLookup,
) -> Result<(PhysicalPlanRef, NameSlice), Error>;

/// Wraps raw parameter [`Datum`] values into constant expressions with inferred types
/// (for binary-protocol callers and unit tests).
// glue: helper converting binary-protocol Datum slices to ExprRef slices
pub fn datums_to_const_exprs(params: &[Datum]) -> Vec<tidb_expression::ExprRef> {
    params
        .iter()
        .map(|d| {
            let mut ft = tidb_types::etc::FieldType::default();
            tidb_types::field_type::infer_param_type_from_underlying_value(&d.get_value(), &mut ft);
            Arc::new(tidb_expression::Expr::Constant(
                tidb_expression::Constant::new(d.clone(), ft),
            )) as tidb_expression::ExprRef
        })
        .collect()
}

/// SetParameterValuesIntoSCtx sets these parameters into session context
/// (`pkg/planner/core/plan_cache.go:61`).
///
/// The markers are not written (plan_cache_utils module doc).
// go: SetParameterValuesIntoSCtx L2 (markers are not written per plan_cache_utils module doc)
pub fn set_parameter_values_into_sctx(
    vars: &mut SessionVars,
    eval_ctx: &dyn tidb_sessionctx::exprctx::EvalContext,
    is_non_prep: bool,
    params: &[tidb_expression::ExprRef],
) -> Result<(), Error> {
    vars.state.plan_cache_params.lock().reset();
    for using_param in params {
        let mut val = using_param.eval(
            eval_ctx,
            &tidb_expression::EvalState::default(),
            tidb_chunk::Row::default(),
        )?;
        if crate::core::common_plans::is_get_var_binary_literal(vars, eval_ctx, using_param) {
            let bin_val = val.to_bytes()?;
            val.set_binary_literal(tidb_types::binary_literal::BinaryLiteral(bin_val));
        }
        vars.state
            .plan_cache_params
            .lock()
            .append(std::slice::from_ref(&val));
    }
    if vars.stmt_ctx().enable_optimizer_debug_trace {
        let val_strs: Vec<tidb_sessionctx::debugtrace::TraceValue> = vars
            .state
            .plan_cache_params
            .lock()
            .all_param_values()
            .iter()
            .map(|v| {
                tidb_sessionctx::debugtrace::TraceValue::string(
                    String::from_utf8_lossy(&v.string()).into_owned(),
                )
            })
            .collect();
        if !val_strs.is_empty() {
            tidb_sessionctx::debugtrace::record_named_values(
                vars.stmt_ctx(),
                vec![(
                    "Parameter datums for EXECUTE",
                    tidb_sessionctx::debugtrace::TraceValue::array(val_strs),
                )],
            );
        }
    }
    vars.state
        .plan_cache_params
        .lock()
        .set_for_non_prep_cache(is_non_prep);
    Ok(())
}

/// planCachePreprocess: the parameter count and values, the metadata lock and schema version
/// of each table, and a new preprocess when the schema changed.
///
/// Step 5 (`admin flush instance plan_cache` expiration) deletes cached plans: there are none
/// (A3). Step 6 (`TblInfo2UnionScan` of dirty tables) is the write path: a read-only session
/// has no dirty table.
///
/// Step 4's `Preprocess` takes the stale read inputs the session evaluated
/// (`stale_read`, [`PlanCacheStaleRead`]).
// go: planCachePreprocess L2 (step 5 deletes cached plans: A3; step 6 is the write path; step 4's stale read inputs are evaluated by the session, PlanCacheStaleRead)
#[allow(clippy::too_many_arguments)]
pub fn plan_cache_preprocess(
    vars: &mut SessionVars,
    eval_ctx: &dyn tidb_sessionctx::exprctx::EvalContext,
    is_non_prepared: bool,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
    domain_accessor: Option<&Arc<dyn tidb_sessionctx::context::DomainAccessor>>,
    pm: Option<&tidb_privilege::PrivilegeManagerRef>,
    stmt: &mut PlanCacheStmt,
    params: &[tidb_expression::ExprRef],
    stale_read: Option<&PlanCacheStaleReadRef>,
) -> Result<(), Error> {
    vars.stmt_ctx()
        .set_stmt_type(stmt.prepared_ast.stmt_type.clone());

    // step 1: check parameter number
    if stmt.params.len() != params.len() {
        return Err(ErrWrongParamCount.clone());
    }

    // step 2: set parameter values
    set_parameter_values_into_sctx(vars, eval_ctx, is_non_prepared, params)?;

    // step 3: add metadata lock and check each table's schema version
    let skip_mdl = !vars.state.txn_ctx.enable_mdl
        || is.schema_meta_version() == 0
        || vars.state.snapshot_infoschema.is_some()
        || vars.state.txn_ctx.is_staleness
        || (crate::core::common_plans::is_auto_commit_txn(vars) && vars.stmt_ctx().is_read_only);
    let mut schema_not_match = false;
    for i in 0..stmt.db_name.len() {
        // Fast path when MDL locking is skipped: borrow `&Arc<TableInfo>` directly from
        // `InfoSchemaV2`'s version-bound hot slot with zero `Arc<dyn Table>` / `Arc<TableInfo>`
        // refcount traffic when the cached `Arc` pointer is unchanged, while still refreshing
        // `stmt.tbls[i]` whenever a reloaded `Arc<TableInfo>` has the same `(id, revision)`
        // (matching Go's `stmt.tbls[i] = newTbl`, `rs-native-opt`).
        if skip_mdl {
            let expected_id = stmt.tbls[i].id;
            let expected_rev = stmt.tbls[i].revision;
            let mut fast_matched = false;
            let mut refreshed_tbl: Option<Arc<tidb_model::TableInfo>> = None;
            is.with_table_by_id(expected_id, &mut |tbl| {
                if let Some(tbl) = tbl
                    && tbl.id == expected_id
                    && tbl.revision == expected_rev
                    && tbl.state == tidb_model::StatePublic
                    && tbl.temp_table_type != tidb_model::TempTableGlobal
                {
                    fast_matched = true;
                    if !Arc::ptr_eq(&stmt.tbls[i], tbl) {
                        refreshed_tbl = Some(Arc::clone(tbl));
                    }
                }
            })?;
            if fast_matched {
                if let Some(new_tbl) = refreshed_tbl {
                    stmt.tbls[i] = new_tbl;
                }
                vars.stmt_ctx_mut().related_table_ids.insert(expected_id);
                stmt.relate_version.insert(expected_id, expected_rev);
                continue;
            }
        }
        let tbl = match is.table_by_id(stmt.tbls[i].id)? {
            Some(tbl) => tbl,
            None => {
                let tbl_by_name = is
                    .table_by_name(&stmt.db_name[i], &stmt.tbls[i].name)
                    .map_err(|err| {
                        if blocked_by(&err).is_some()
                            || tidb_base::incompatible_metadata::is_incompatible_metadata(&err)
                            || crate::core::plan_cache_utils::is_table_not_resident(&err).is_some()
                        {
                            return err;
                        }
                        schema_change_caused_error(&err)
                    })?;
                // Table ID is changed, for example, drop & create table, truncate table.
                stmt.relate_version.remove(&stmt.tbls[i].id);
                tbl_by_name
            }
        };
        // newTbl is the 'should be used' table info for this execution.
        let tbl_id = tbl.id;
        let new_tbl = match try_lock_mdl_and_update_schema_if_necessary(
            vars,
            &stmt.db_name[i],
            tbl,
            is,
            domain_is,
            domain_accessor.map(|d| d.as_ref()),
        ) {
            Ok(t) => t,
            Err(err) => {
                // A boundary stub or SIEVE-miss sentinel stops the statement (it is refused, or an
                // async warm-up retry handles it) instead of being logged like Go's errors (D13.1
                // spec §3.3).
                if blocked_by(&err).is_some()
                    || tidb_base::incompatible_metadata::is_incompatible_metadata(&err)
                    || crate::util::domainmisc::is_latest_table_not_resident(&err).is_some()
                    || crate::core::plan_cache_utils::is_table_not_resident(&err).is_some()
                {
                    return Err(err);
                }
                tidb_base::log_warn!(
                    "meet error during tryLockMDLAndUpdateSchemaIfNecessary",
                    "table name" => stmt.tbls[i].name.o.as_str(),
                    "error" => &err,
                );
                // Invalid the cache key related fields to avoid using plan cache.
                stmt.relate_version.insert(tbl_id, u64::MAX);
                schema_not_match = true;
                continue;
            }
        };
        if stmt.tbls[i].revision != new_tbl.revision {
            schema_not_match = true;
        }
        // Update the cache key related fields.
        stmt.relate_version.insert(new_tbl.id, new_tbl.revision);
        if !Arc::ptr_eq(&stmt.tbls[i], &new_tbl) {
            stmt.tbls[i] = new_tbl;
        }
    }

    // step 4: check schema version
    let forced = stale_read.is_some_and(|s| s.lock().forced);
    if schema_not_match || stmt.schema_version != is.schema_meta_version() || forced {
        // In order to avoid some correctness issues, we have to clear the
        // cached plan once the schema version is changed.
        // Cached plan in prepared struct does NOT have a "cache key" with
        // schema version like prepared plan cache key
        stmt.point_get.executor = None;
        stmt.point_get.column_infos = None;
        // If the schema version has changed we need to preprocess it again,
        // if this time it failed, the real reason for the error is schema changed.
        // Example:
        // When running update in prepared statement's schema version distinguished from the one of execute statement
        // We should reset the tableRefs in the prepared update statements, otherwise, the ast nodes still hold the old
        // tableRefs columnInfo which will cause chaos in logic of trying point get plan. (should ban non-public column)
        let ret = PreprocessorReturn {
            info_schema: Some(InfoSchemaHandle(is.snapshot())),
            ..Default::default()
        };
        let mut node_w = new_node_w(&mut stmt.prepared_ast.stmt);
        node_w.set_raw_sql(
            &stmt.stmt_raw_bytes,
            tidb_parser::resolve_parse_encoding(stmt.parse_charset_client),
        );
        // A copy: the session may compile the statement again after this one (its other compile
        // retries), and step 4 runs again there with the same inputs.
        let stale_read_inputs = stale_read.and_then(|s| s.lock().inputs.clone());
        let prefetched = stale_read_inputs.is_some();
        let mut opts: Vec<PreprocessOpt> = vec![
            Box::new(in_prepare),
            with_preprocessor_return(ret),
            with_stale_read_inputs(stale_read_inputs.unwrap_or_default()),
        ];
        if let Some(d) = domain_is {
            opts.push(with_domain_info_schema(d.snapshot()));
        }
        if let Some(da) = domain_accessor {
            opts.push(crate::core::preprocess::with_domain_accessor(Arc::clone(
                da,
            )));
        }
        if let Some(pm) = pm {
            opts.push(crate::core::preprocess::with_privilege_manager(Arc::clone(
                pm,
            )));
        }
        let (_, res) = preprocess(vars, &mut node_w, opts);
        if let Err(err) = res {
            if tidb_sessiontxn::staleread::is_missing_stale_read_input(&err) {
                // The processor needs a value the session has not evaluated yet: ask for it
                // (PlanCacheStaleRead). After the session evaluated them, a missing value is
                // a defect: an internal error, not Go's schema change error.
                if let Some(s) = stale_read
                    && !prefetched
                {
                    s.lock().forced = true;
                    return Err(err_plan_cache_needs_stale_read_inputs());
                }
                return Err(err);
            }
            if blocked_by(&err).is_some()
                || crate::util::domainmisc::is_latest_table_not_resident(&err).is_some()
                || crate::core::plan_cache_utils::is_table_not_resident(&err).is_some()
            {
                return Err(err);
            }
            return Err(schema_change_caused_error(&err));
        }
        stmt.resolve_ctx = node_w.get_resolve_context();
        stmt.schema_version = is.schema_meta_version();
        // Clear stale definer view visit_infos captured under the old schema version;
        // rebuilt plans refresh both `stmt` and `PlanCacheValue`.
        stmt.definer_visit_infos = Arc::from([]);
    }

    // step 5: handle expiration: no cached plan to delete (A3).
    // step 6: initialize the tableInfo2UnionScan: no dirty table on a read-only session.
    Ok(())
}

/// `plannererrors.ErrSchemaChanged.GenWithStack("Schema change caused error: %s", err.Error())`.
// glue: the error of planCachePreprocess
fn schema_change_caused_error(err: &Error) -> Error {
    ErrSchemaChanged.gen_with_stack(
        "Schema change caused error: %s",
        vec![Arg::from(
            String::from_utf8_lossy(&err.error()).into_owned(),
        )],
    )
}

/// Built `(visit_infos, definer_visit_infos)` returned alongside a newly generated plan so
/// `PlanCacheStmt` and `PlanCacheValue` stay current after schema changes (`CREATE OR REPLACE VIEW`).
// glue: schema-change-safe privilege snapshot callback output
pub type BuiltPrivInfos = (
    Vec<crate::core::planbuilder::VisitInfo>,
    Vec<crate::core::planbuilder::DefinerViewVisitInfo>,
);

/// Variant of [`OptimizeAstNodeFn`] that also returns the freshly built [`BuiltPrivInfos`].
// glue: internal callback for optimize_exec_stmt -> plan_cache
pub type OptimizeAstNodeWithPrivsFn<'f> =
    &'f mut dyn FnMut(
        &mut SessionVars,
        &mut NodeW<'_>,
        &dyn InfoSchemaLookup,
    ) -> Result<(PhysicalPlanRef, NameSlice, Option<BuiltPrivInfos>), Error>;

/// GetPlanFromPlanCache is the entry point of Plan Cache.
/// It tries to get a valid cached plan from plan cache.
/// If there is no such a plan, it'll call the optimizer to generate a new one.
/// isNonPrepared indicates whether to use the non-prepared plan cache or the prepared plan cache.
///
/// `parts` is the statement's planning context (Go's `sctx`: the expression context the
/// rebuild evaluates the parameters in, and the domain's instance plan cache). The only
/// cache is the instance-level one (the plan-cache exception A3).
// go: GetPlanFromPlanCache L2 (the planning context is passed as its parts; only the instance cache, A3 spec §1.2)
#[allow(clippy::too_many_arguments)]
pub fn get_plan_from_plan_cache(
    parts: &SessionPlanCtx,
    vars: &mut SessionVars,
    is_non_prepared: bool,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
    stmt: &mut PlanCacheStmt,
    params: &[tidb_expression::ExprRef],
    optimize_ast_node: OptimizeAstNodeFn<'_>,
) -> Result<(PhysicalPlanRef, NameSlice), Error> {
    get_plan_from_plan_cache_with_privs(
        parts,
        vars,
        is_non_prepared,
        is,
        domain_is,
        stmt,
        params,
        &mut |v, n, is| optimize_ast_node(v, n, is).map(|(p, names)| (p, names, None)),
    )
}

/// Like [`get_plan_from_plan_cache`], capturing freshly built `VisitInfo`s and
/// `DefinerViewVisitInfo`s on cache miss so both `stmt` and the cached `PlanCacheValue`
/// refresh after schema changes (`CREATE OR REPLACE VIEW`).
// go-part: GetPlanFromPlanCache
#[allow(clippy::too_many_arguments)]
pub fn get_plan_from_plan_cache_with_privs(
    parts: &SessionPlanCtx,
    vars: &mut SessionVars,
    is_non_prepared: bool,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
    stmt: &mut PlanCacheStmt,
    params: &[tidb_expression::ExprRef],
    optimize_ast_node: OptimizeAstNodeWithPrivsFn<'_>,
) -> Result<(PhysicalPlanRef, NameSlice), Error> {
    let (cached, param_types) = get_cached_plan(
        parts,
        vars,
        is_non_prepared,
        is,
        domain_is,
        stmt,
        params,
        |_| true,
    )?;
    if let Some(res) = cached {
        return Ok(res);
    }

    generate_new_plan_with_privs(
        parts,
        vars,
        is_non_prepared,
        is,
        stmt,
        &param_types,
        optimize_ast_node,
    )
}

/// The parameters' types of one execution.
pub(crate) type ParamTypes = smallvec::SmallVec<[FieldType; 8]>;

/// `GetPlanFromPlanCache` up to the point where a new plan has to be generated: the plan of a
/// cache hit adjusted to this execution (`None`: a miss), and the parameters' types. A cached
/// value that `accept` refuses is a miss that leaves no trace of the hit.
// go-part: GetPlanFromPlanCache
#[allow(clippy::too_many_arguments)]
pub(crate) fn get_cached_plan(
    parts: &SessionPlanCtx,
    vars: &mut SessionVars,
    is_non_prepared: bool,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
    stmt: &mut PlanCacheStmt,
    params: &[tidb_expression::ExprRef],
    accept: impl FnOnce(&PlanCacheValue) -> bool,
) -> Result<(Option<(PhysicalPlanRef, NameSlice)>, ParamTypes), Error> {
    let eval_ctx = parts.expr_ctx.get_eval_ctx();
    plan_cache_preprocess(
        vars,
        eval_ctx.as_ref(),
        is_non_prepared,
        is,
        domain_is,
        parts.domain_accessor.as_ref(),
        parts.privilege_manager.as_ref(),
        stmt,
        params,
        parts.plan_cache_stale_read.as_ref(),
    )?;

    let cache_enabled;
    {
        let tracker = &vars.stmt_ctx().plan_cache_tracker;
        if is_non_prepared {
            tracker.set_cache_type(SessionNonPrepared);
            cache_enabled = vars.enable_non_prepared_plan_cache; // plan-cache might be disabled after prepare.
        } else {
            tracker.set_cache_type(SessionPrepared);
            cache_enabled = vars.enable_prepared_plan_cache;
        }
        if stmt.stmt_cacheable && cache_enabled {
            tracker.enable_plan_cache();
        }
        if !stmt.uncacheable_reason.is_empty() {
            tracker.warn_skip_plan_cache(&stmt.uncacheable_reason);
        }
    }

    let mut binding = String::new();
    if vars.stmt_ctx().plan_cache_tracker.use_cache() {
        let (b, cacheable, reason) = new_plan_cache_key(
            vars,
            stmt,
            &PlanCacheKeyEnv {
                domain_is,
                stats_handle: parts.stats_handle.as_deref(),
                domain_accessor: parts.domain_accessor.as_deref(),
            },
        )?;
        binding = b;
        if !cacheable {
            vars.stmt_ctx()
                .plan_cache_tracker
                .set_skip_plan_cache(&reason);
        }
    }

    let mut param_types = ParamTypes::with_capacity(params.len());
    parse_param_types_into(vars, eval_ctx.as_ref(), params, &mut param_types);
    // glue: a TiKV-only re-plan of a statement Go plans on TiFlash always misses in Go (its
    // TiFlash plan is never cached), even when this session cached the same key earlier under
    // a real `tikv,tidb` setting (ruling R62, D05.3 spec §12)
    let tiflash_replanned = vars
        .stmt_ctx()
        .tiflash_replanned
        .load(std::sync::atomic::Ordering::SeqCst);
    if vars.stmt_ctx().plan_cache_tracker.use_cache()
        && !tiflash_replanned
        && let Some(cache) = instance_plan_cache(parts)
    {
        let cache_key = stmt.cache_key.clone();
        if let Some(adjusted) = cache.with_cached_value(&cache_key, &param_types, |cached_val| {
            if !accept(cached_val) {
                return Ok(None);
            }
            adjust_cached_plan(parts, vars, is, cached_val, is_non_prepared, &binding, stmt)
        }) && let Some(res) = adjusted?
        {
            return Ok((Some(res), param_types));
        }
    }
    Ok((None, param_types))
}

/// instancePlanCacheEnabled: `tidb_enable_instance_plan_cache` (default ON in tidb-rs, A3
/// decision 1). Go's test context key `PlanCacheKeyEnableInstancePlanCache` is not needed:
/// tests set the variable.
// go: instancePlanCacheEnabled L2 (no test context key)
pub fn instance_plan_cache_enabled() -> bool {
    tidb_sessionctx::variable::tidb_vars::EnableInstancePlanCache
        .load(std::sync::atomic::Ordering::SeqCst)
}

/// The domain's instance plan cache when it is enabled (`None`: off, or no domain).
// glue: domain.GetDomain(sctx).GetInstancePlanCache() with instancePlanCacheEnabled
fn instance_plan_cache(parts: &SessionPlanCtx) -> Option<&InstancePlanCacheImpl> {
    if !instance_plan_cache_enabled() {
        return None;
    }
    parts
        .instance_plan_cache
        .as_ref()?
        .as_any()
        .downcast_ref::<InstancePlanCacheImpl>()
}

/// adjustCachedPlan: the privilege check, the rebuild of the ranges for the current
/// parameters (path copying, A3 spec §3.2), then what a hit records. `None`: the cached plan
/// cannot be used (the caller optimizes a new one). When the statement has no plan digest
/// of its own (it never generated a plan in this session, so the hit is another session's
/// plan in the instance-wide cache), the digest recorded on the cached value is reported.
// go: adjustCachedPlan L2 (the planning context is passed as its parts; the cached value's digest when the statement has none, A3)
#[allow(clippy::too_many_arguments)]
fn adjust_cached_plan(
    parts: &SessionPlanCtx,
    vars: &mut SessionVars,
    is: &dyn InfoSchemaLookup,
    cached_val: &PlanCacheValue,
    is_non_prepared: bool,
    bind_sql: &str,
    stmt: &mut PlanCacheStmt,
) -> Result<Option<(PhysicalPlanRef, NameSlice)>, Error> {
    vars.found_in_plan_cache = false;
    check_prepared_priv_with_cached(
        vars,
        is,
        parts.privilege_manager.as_deref(),
        stmt,
        Some(cached_val),
    )?;
    if let Some(vis) = &cached_val.visit_infos
        && !Arc::ptr_eq(&stmt.visit_infos, vis)
    {
        stmt.visit_infos = Arc::clone(vis);
    }
    if let Some(dvis) = &cached_val.definer_visit_infos
        && !Arc::ptr_eq(&stmt.definer_visit_infos, dvis)
    {
        stmt.definer_visit_infos = Arc::clone(dvis);
    }
    let plan = {
        // Rebuilding the ranges may use only `vars` and `expr_ctx`: this context carries no info
        // schema. A rebuild that needs one (`PointGetPlan::prune_partitions` takes the table from
        // `domain_info_schema` and falls back to `mock_table_from_meta` without it) must get it
        // set here first.
        let mut ctx = PlanCtx::new(vars, Arc::clone(&parts.expr_ctx));
        match rebuild_plan4_cached_plan(&mut ctx, &cached_val.plan)? {
            Some(p) => p,
            None => return Ok(None),
        }
    };
    vars.found_in_plan_cache = true;
    if !bind_sql.is_empty() {
        // We're using binding, set this to true.
        vars.found_in_binding = true;
    }
    super::metrics::get_plan_cache_hit_counter(is_non_prepared).inc();
    if stmt.plan_digest.is_some() {
        vars.stmt_ctx_mut()
            .set_plan_digest(stmt.normalized_plan.clone(), stmt.plan_digest.clone());
    } else {
        // The statement never generated a plan in this session: the hit is a plan another
        // session generated (the instance-wide cache, A3). Go's session-level cache would
        // have missed here; report the digest recorded when the cached plan was generated
        // instead of recomputing one from the rebuilt plan (A3 spec, maintainer decision).
        vars.stmt_ctx_mut().set_plan_digest(
            cached_val.normalized_plan.clone(),
            cached_val.plan_digest.clone(),
        );
    }
    vars.stmt_ctx_mut().stmt_hints = cached_val.stmt_hints.clone_hints();
    vars.stmt_ctx_mut()
        .set_plan_cache_col_slot(Some(Arc::clone(&cached_val.server_col_cache)));
    Ok(Some((plan, cached_val.output_columns.clone())))
}

/// generateNewPlan call the optimizer to generate a new plan for current statement
/// and try to add it to cache
///
/// The plan goes into the instance cache as it is (no clone: it is sealed and shared, A3
/// spec §3.3); a plan with an operator the instance cache cannot hold is silently not cached
/// (Go's failed `CloneForPlanCache`). The flush generation is read before optimizing (A3
/// spec §3.4). The plan digest is computed whenever the plan is cacheable (`UseCache()`), as
/// in Go, with or without an instance cache; `SetPlan` is done by `Compile` for the final
/// plan. The prepared statement's AST keeps spans into the
/// text PREPARE parsed (`StmtText`), which the node wrapper carries to the planner (Go's
/// nodes keep their own text).
// go: generateNewPlan L2 (no clone; the flush generation; the node carries the statement text)
pub fn generate_new_plan(
    parts: &SessionPlanCtx,
    vars: &mut SessionVars,
    is_non_prepared: bool,
    is: &dyn InfoSchemaLookup,
    stmt: &mut PlanCacheStmt,
    param_types: &[FieldType],
    optimize_ast_node: OptimizeAstNodeFn<'_>,
) -> Result<(PhysicalPlanRef, NameSlice), Error> {
    generate_new_plan_with_privs(
        parts,
        vars,
        is_non_prepared,
        is,
        stmt,
        param_types,
        &mut |v, n, is| optimize_ast_node(v, n, is).map(|(p, names)| (p, names, None)),
    )
}

#[allow(clippy::too_many_arguments)]
fn generate_new_plan_with_privs(
    parts: &SessionPlanCtx,
    vars: &mut SessionVars,
    is_non_prepared: bool,
    is: &dyn InfoSchemaLookup,
    stmt: &mut PlanCacheStmt,
    param_types: &[FieldType],
    optimize_ast_node: OptimizeAstNodeWithPrivsFn<'_>,
) -> Result<(PhysicalPlanRef, NameSlice), Error> {
    super::metrics::get_plan_cache_miss_counter(is_non_prepared).inc();
    let flush_gen = instance_plan_cache(parts).map(|c| c.flush_generation());
    vars.stmt_ctx_mut().in_prepared_plan_building = true;
    let resolve_ctx = std::sync::Arc::clone(&stmt.resolve_ctx);
    let stmt_ast: &mut Stmt = &mut stmt.prepared_ast.stmt;
    let mut node_w = new_node_w_with_ctx(stmt_ast, resolve_ctx);
    node_w.set_raw_sql(
        &stmt.stmt_raw_bytes,
        tidb_parser::resolve_parse_encoding(stmt.parse_charset_client),
    );
    let res = optimize_ast_node(vars, &mut node_w, is);
    vars.stmt_ctx_mut().in_prepared_plan_building = false;
    let (p, names, built_privs) = res?;
    let shared_privs = built_privs.map(|(vis, dvis)| {
        let vis: Arc<[crate::core::planbuilder::VisitInfo]> = Arc::from(vis);
        let dvis: Arc<[crate::core::planbuilder::DefinerViewVisitInfo]> = Arc::from(dvis);
        stmt.visit_infos = Arc::clone(&vis);
        stmt.definer_visit_infos = Arc::clone(&dvis);
        (vis, dvis)
    });

    // check whether this plan is cacheable.
    if vars.stmt_ctx().plan_cache_tracker.use_cache() {
        let (cacheable, reason) =
            is_plan_cacheable(vars, &p, param_types.len(), stmt.limits, stmt.has_subquery)?;
        if !cacheable {
            vars.stmt_ctx()
                .plan_cache_tracker
                .set_skip_plan_cache(&reason);
        }
    }

    // put this plan into the plan cache.
    if vars.stmt_ctx().plan_cache_tracker.use_cache() {
        let (normalized_plan, plan_digest) = {
            let ctx = parts.plan_ctx(vars);
            crate::core::encode::normalize_plan(&ctx, &p)
        };
        stmt.normalized_plan = normalized_plan;
        stmt.plan_digest = Some(plan_digest);
        vars.stmt_ctx_mut()
            .set_plan_digest(stmt.normalized_plan.clone(), stmt.plan_digest.clone());
    }
    if vars.stmt_ctx().plan_cache_tracker.use_cache()
        && let (Some(cache), Some(flush_gen)) = (instance_plan_cache(parts), flush_gen)
        && let Some(mut cached) =
            new_plan_cache_value(&p, &names, param_types, &vars.stmt_ctx().stmt_hints)
    {
        cached.set_plan_digest(stmt.normalized_plan.clone(), stmt.plan_digest.clone());
        if let Some((vis, dvis)) = shared_privs {
            cached.set_visit_infos(vis, dvis);
        }
        let cached = Arc::new(cached);
        let col_slot = Arc::clone(&cached.server_col_cache);
        cache.put(&stmt.cache_key, cached, param_types, flush_gen);
        vars.stmt_ctx_mut().set_plan_cache_col_slot(Some(col_slot));
    } else {
        vars.stmt_ctx_mut().set_plan_cache_col_slot(None);
    }
    vars.found_in_plan_cache = false;
    Ok((p, names))
}

/// The plan of an autocommit `EXECUTE` whose prepared statement has already run as a point get
/// under this schema version, from the instance plan cache. `None` when anything asks for the
/// general path ([`crate::optimize::optimize_stmt`]), which then plans the statement from the
/// start: the caller only takes back the warnings added here.
///
/// This is `OptimizeExecStmt` for a cache hit, without the planning context that only a miss
/// needs. The parameter check, the cache key, the lookup, the privilege check and the rebuild
/// for the parameters are the general path's own functions ([`get_cached_plan`]).
///
/// `is_read_only` of the statement context must be set. `is` is the transaction's InfoSchema
/// without the overlays of a transaction, which an autocommit read does not have.
// glue: short planning path of a cached point get (rs-native-opt; Go's OptimizeExecStmt builds little enough per statement not to need one)
pub fn optimize_cached_point_get(
    parts: &SessionPlanCtx,
    vars: &mut SessionVars,
    is: &dyn InfoSchemaLookup,
    domain_is: Option<&dyn InfoSchemaLookup>,
    stmt: &mut PlanCacheStmt,
    params: &[tidb_expression::ExprRef],
) -> Option<(PhysicalPlanRef, NameSlice)> {
    // The point get executor is kept by the first run at the maximum timestamp, and dropped by
    // `plan_cache_preprocess` when the schema version changed.
    if stmt.point_get.executor.is_none()
        || stmt.schema_version != is.schema_meta_version()
        || !stmt.stmt_cacheable
        || !stmt.uncacheable_reason.is_empty()
        || stmt.snapshot_ts_evaluator.is_some()
        || stmt.for_update_read
        || stmt.has_subquery
        || stmt.params.len() != params.len()
    {
        return None;
    }
    if !vars.enable_prepared_plan_cache
        || !crate::core::common_plans::is_auto_commit_txn(vars)
        || !vars.stmt_ctx().is_read_only
        || vars.stmt_ctx().is_staleness
        || vars.stmt_ctx().enable_optimizer_debug_trace
        || vars.state.snapshot_infoschema.is_some()
    {
        return None;
    }
    crate::optimize::reset_for_build(vars);
    let before_visit_infos = Arc::clone(&stmt.visit_infos);
    vars.stmt_ctx_mut().tables = crate::core::planbuilder::get_db_table_info(&stmt.visit_infos);
    // An error is reported by the general path, which meets it again.
    let (hit, _) = get_cached_plan(parts, vars, false, is, domain_is, stmt, params, |cached| {
        // Hints that change the session are applied by the general path (`Optimize`'s deferred
        // function).
        cached.stmt_hints.set_vars.is_empty()
            && !cached.stmt_hints.has_resource_group
            && cached
                .plan
                .as_any()
                .downcast_ref::<crate::core::point_get_plan::PointGetPlan>()
                .is_some_and(|p| !p.lock)
    })
    .ok()?;
    let (plan, names) = hit?;
    // The hit was another session's plan.
    if !Arc::ptr_eq(&before_visit_infos, &stmt.visit_infos) {
        vars.stmt_ctx_mut().tables = crate::core::planbuilder::get_db_table_info(&stmt.visit_infos);
    }
    crate::core::plan_cache_heap_size::seal_exec_meta_tree(plan.as_ref());
    Some((plan, names))
}

/// GetParamSQLFromAST returns the parameterized SQL bytes and extracted parameter datums
/// without mutating the input AST (`pkg/planner/core/plan_cache_param.go:96`).
///
/// L2: Rust's `tidb_parser::restore_for_non_prep_plan_cache` performs parameterization and
/// restore in a single read-only pass over `&Stmt`, so Go's `RestoreASTWithParams` and
/// `paramRestorer` (which undo Go's in-place mutation) are not needed. `default_db` qualifies
/// unqualified `TableName`s because Rust's `Preprocessor` is read-only.
// go: pkg/planner/core/plan_cache_param.go GetParamSQLFromAST L2 (single-pass read-only restore over &Stmt; RestoreASTWithParams and paramRestorer are unnecessary)
pub fn get_param_sql_from_ast(
    stmt: &Stmt,
    raw_sql: &[u8],
    default_db: &str,
) -> Result<(Vec<u8>, Vec<tidb_types::datum::Datum>), Error> {
    let (param_sql, params) = parameterize_ast(stmt, raw_sql, default_db)?;
    let param_vals = params
        .into_iter()
        .map(crate::core::point_get_plan::value_expr_datum)
        .collect();
    Ok((param_sql, param_vals))
}

/// ParameterizeAST parameterizes this statement in a single read-only pass
/// (`pkg/planner/core/plan_cache_param.go:114`).
// go: pkg/planner/core/plan_cache_param.go ParameterizeAST L2 (read-only single-pass restore over &Stmt; never mutates stmt)
pub fn parameterize_ast<'a>(
    stmt: &'a Stmt,
    raw_sql: &[u8],
    default_db: &str,
) -> Result<(Vec<u8>, Vec<&'a tidb_parser::ast::ValueExpr>), Error> {
    tidb_parser::restore_for_non_prep_plan_cache(stmt, raw_sql, default_db).map_err(Error::plain)
}

/// Params2Expressions converts extracted parameter datums to constant expressions
/// (`pkg/planner/core/plan_cache_param.go:175`).
// go: pkg/planner/core/plan_cache_param.go Params2Expressions L1
pub fn params_to_expressions(
    params: Vec<tidb_types::datum::Datum>,
) -> Vec<tidb_expression::ExprRef> {
    params
        .into_iter()
        .map(|p| {
            let mut tp = FieldType::default();
            tidb_types::field_type::infer_param_type_from_datum(&p, &mut tp);
            Arc::new(tidb_expression::Expr::Constant(
                tidb_expression::Constant::new(p, tp),
            ))
        })
        .collect()
}

/// ParseParameterizedSQL parses parameterized SQL bytes with the session's `sql_mode`,
/// parser config, and charset/collation variables (`pkg/planner/core/plan_cache_param.go:192`).
// go: pkg/planner/core/plan_cache_param.go ParseParameterizedSQL L1 [M-CTX]
pub fn parse_parameterized_sql(vars: &SessionVars, param_sql: &[u8]) -> Result<Stmt, Error> {
    parse_parameterized_sql_with_markers(vars, param_sql).map(|(stmt, _)| stmt)
}

/// Like [`parse_parameterized_sql`], also returning the parser's `param_markers` count for
/// [`crate::core::plan_cache_utils::generate_plan_cache_stmt_with_ast_bytes`].
// go-part: pkg/planner/core/plan_cache_param.go ParseParameterizedSQL L1 [M-CTX]
pub(crate) fn parse_parameterized_sql_with_markers(
    vars: &SessionVars,
    param_sql: &[u8],
) -> Result<(Stmt, usize), Error> {
    let opts = vars.parse_options(true);
    let mut out =
        tidb_parser::parse_bytes(param_sql, &opts).map_err(|e| Error::plain(e.to_string()))?;
    if out.stmts.len() != 1 {
        return Err(Error::plain("unexpected multiple statements"));
    }
    Ok((out.stmts.swap_remove(0), out.param_markers))
}

/// checkPreparedPriv checks the privilege of the prepared statement against the session's live
/// `PrivilegeManager` and current `active_roles` (no cached boolean decision,
/// `specs/D04.1-privilege/spec.md` §5.2 item 8). `CheckTableLock` belongs to the write path.
// go: checkPreparedPriv L2 (CheckTableLock: write path)
pub fn check_prepared_priv(
    vars: &SessionVars,
    is: &dyn InfoSchemaLookup,
    pm: Option<&dyn tidb_privilege::PrivilegeManager>,
    stmt: &PlanCacheStmt,
) -> Result<(), Error> {
    check_prepared_priv_with_cached(vars, is, pm, stmt, None)
}

/// Checks prepared privileges using `cached_val`'s refreshed `visit_infos` / `definer_visit_infos`
/// when available (covering post-DDL `CREATE OR REPLACE VIEW` rebuilds and cross-session
/// instance plan cache hits), falling back to `stmt`'s fields otherwise.
// go-part: checkPreparedPriv
fn check_prepared_priv_with_cached(
    vars: &SessionVars,
    is: &dyn InfoSchemaLookup,
    pm: Option<&dyn tidb_privilege::PrivilegeManager>,
    stmt: &PlanCacheStmt,
    cached_val: Option<&PlanCacheValue>,
) -> Result<(), Error> {
    if let Some(pm) = pm {
        let raw_visit_infos = cached_val
            .and_then(|c| c.visit_infos.as_deref())
            .unwrap_or(&stmt.visit_infos);
        crate::core::optimizer::check_privilege_with_tmp_filter(
            &vars.active_roles,
            pm,
            is,
            Some(&stmt.prepared_ast.stmt),
            raw_visit_infos,
        )?;
        let definer_visit_infos = cached_val
            .and_then(|c| c.definer_visit_infos.as_deref())
            .unwrap_or(&stmt.definer_visit_infos);
        for dv in definer_visit_infos {
            for v in &dv.visit_infos {
                if !pm.request_verification_with_user(
                    &v.db,
                    &v.table,
                    &v.column,
                    tidb_base::mysql::PrivilegeType(v.privilege),
                    dv.definer.as_ref(),
                ) {
                    return Err(tidb_base::dbterror::plannererrors::ErrViewInvalid
                        .gen_with_stack_by_args(tidb_base::go_args![
                            dv.db.clone(),
                            dv.view.clone()
                        ]));
                }
            }
        }
    }
    Ok(())
}

/// IsSafeToReusePointGetExecutor checks whether this is a PointGet Plan and safe to reuse its executor.
///
/// Go reads the stale-read flag through `staleread.IsStmtStaleness(sctx)`, which is the
/// statement context's `IsStaleness`; the planner reads it from the session variables
/// directly (`sessiontxn` is above the planner). `Compile` calls this for the point plan
/// short path (D05.3 spec §10.1), whose `ExecStmt.PointGet` reuses the executor kept in the
/// prepared statement.
// go: IsSafeToReusePointGetExecutor L1
pub fn is_safe_to_reuse_point_get_executor(
    vars: &SessionVars,
    is: &dyn InfoSchemaLookup,
    stmt: &PlanCacheStmt,
) -> bool {
    if vars.stmt_ctx().is_staleness {
        return false;
    }
    // check auto commit
    if !crate::core::common_plans::is_auto_commit_txn(vars) {
        return false;
    }
    if stmt.schema_version != is.schema_meta_version() {
        return false;
    }
    true
}
