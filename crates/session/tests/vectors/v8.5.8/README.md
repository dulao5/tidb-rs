# Go-generated vectors (v8.5.8) replayed by tidb-session

`<target>/<domain>.jsonl.gz` are copied unmodified from the tidb-rs-tracker repository
(`vectors/v8.5.8/<target>/`).

| domain | generator | `arm64` sha256 | `amd64` sha256 |
|---|---|---|---|
| `staleread_asof` (`CalculateAsOfTsExpr`, D05.4 stale read SR1) | `govec` (Go TiDB v8.5.8 `8b857efa2`, go1.25.12, seed 20261218), 370 records; tracker#323 | `9e74c93883c53860819c00edff0337684ff572841f18a1d9df507f28ab88c464` (generated locally) | `7d2f04168c9fd5be962b555fa3a79e4eddaa8749e6796abecf40d9dea8c60f6a` (GOARCH=amd64, GOAMD64=v1; tracker#323 CI artifact, run 50212095682) |

`resetstmt` comes from its own tracker PR (see `govec_resetstmt.rs`). The two targets of
`staleread_asof` hold the same records.
