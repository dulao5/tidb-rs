//! `@@instance.x` in the lowered statement: Go TiDB v8.5.8 has no instance scope, so its
//! parser (`pkg/parser/parser.y:10980-10995`, `11091-11108`) gives the system variable named
//! `instance.x`, and the planner and the SET executor then look up that name like any other
//! (`variable.GetSysVar`). It is not refused as an "instance" form here.
use tidb_sql::Statement;
use tidb_sql::ir::{Expr, Field, SetAssignment, SetValue};
use tidb_sql::parse_and_lower;

#[test]
fn select_double_at_instance_is_the_variable_instance_dot_x() {
    let lowered = parse_and_lower("SELECT @@instance.x").expect("lowers");
    let Statement::Select(sel) = lowered.stmt else {
        panic!("expected SELECT");
    };
    let Field::Expr { expr, .. } = &sel.fields[0] else {
        panic!("expected an expression field");
    };
    assert_eq!(
        expr,
        &Expr::SysVar {
            name: "instance.x".into(),
            global: false,
            explicit_scope: false,
        }
    );
}

#[test]
fn set_double_at_instance_assigns_the_session_variable_instance_dot_x() {
    let lowered = parse_and_lower("SET @@INSTANCE.x = 1").expect("lowers");
    let Statement::Set(assignments) = lowered.stmt else {
        panic!("expected SET");
    };
    let [
        SetAssignment::SysVar {
            name,
            global,
            value,
        },
    ] = assignments.as_slice()
    else {
        panic!("expected one system variable assignment: {assignments:?}");
    };
    assert_eq!((name.as_str(), *global), ("instance.x", false));
    assert!(matches!(value, SetValue::Literal(_)), "{value:?}");
}
