//! Test-only crate for `tidb-expr-pushdown`: the coprocessor evaluation oracle
//! (`tests/copr_eval_oracle.rs`) and the regression tests of the vendored TiKV fork's panic
//! fixes (`tests/tikv_local_patches.rs`).
//!
//! The library is empty. The crate exists so that the vendored TiKV crates the oracle needs
//! stay out of `tidb-expr-pushdown`'s own dev-dependencies, and so that no other crate can
//! depend on it (`layers.toml` `[test_only]`).
