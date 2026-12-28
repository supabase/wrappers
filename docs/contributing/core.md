[`supabase/wrappers`](https://github.com/supabase/wrappers) is open source. PRs and issues are welcome.

## Development

Requirements:

- [Rust](https://www.rust-lang.org/)
- [Cargo](https://doc.rust-lang.org/cargo/)
- [Docker](https://www.docker.com/)
- [pgrx](https://github.com/pgcentralfoundation/pgrx)

### Testing

Tests are located in each FDW's `tests.rs` file. For example, Stripe FDW tests are in `wrappers/src/fdw/stripe_fdw/tests.rs` file.

To run the tests locally, we need to start the mock containers first:

```bash
cd wrappers
docker-compose -f .ci/docker-compose.yaml up -d
```

And then build all Wasm FDW packages:

```bash
find ../wasm-wrappers/fdw/ -name "Cargo.toml" -exec cargo component build --release --target wasm32-unknown-unknown --manifest-path {} \;
```

Now we can run all the tests:

```bash
cargo pgrx test --features "all_fdws pg15"
```

You can also run the native or Wasm FDW tests individually:

```bash
# run native FDW tests only
cargo pgrx test --features "native_fdws pg15"

# or run Wasm FDW tests only
cargo pgrx test --features "wasm_fdw pg15"
```

#### Mock tests

Some FDWs have mock tests in a `tests/mock.rs` file of their crate, which `cargo pgrx test` doesn't run.
They are plain `cargo test` tests that connect to a running Postgres with `wrappers` installed and point the FDW
at WireMock (started by the compose file above), which serves the stubs in `wrappers/dockerfiles/wiremock/mappings/<name>/`.
The tests fail if either of these is not set:

- `WRAPPERS_MOCK_DB_CONNECTION_INFO`: libpq connection string of the Postgres
- `WIREMOCK_URI`: base URL of WireMock

```bash
cargo pgrx install --features "wasm_fdw pg15" --pg-config $(cargo pgrx info pg-config pg15)
cargo pgrx start pg15
cd ..
WRAPPERS_MOCK_DB_CONNECTION_INFO="host=localhost port=28815 user=$USER dbname=postgres" \
WIREMOCK_URI="http://localhost:8097" \
  cargo test -p cal_fdw --test mock
```

To add mock tests for another FDW, put its stubs in `wrappers/dockerfiles/wiremock/mappings/<name>/` and its tests in
`tests/mock.rs` of its crate, with `postgres` and `ureq` as dev-dependencies. Shared helpers are in
`wrappers/tests/utils/mod.rs`; include them with a `#[path]` relative to `tests/mock.rs`. See `cal_fdw` for an example.
CI runs the mock tests from `.github/workflows/test_wrappers.yml`.

### Interactive PSQL Development

To reduce the iteration cycle, you may want to launch a psql prompt with `wrappers` installed to experiment a single FDW like below:

```bash
cd wrappers
cargo pgrx run pg15 --features clickhouse_fdw
```

Try out the SQLs in the psql prompt with the `wrappers` extension installed like below:

```sql
create extension if not exists wrappers;

create foreign data wrapper wasm_wrapper
  handler wasm_fdw_handler
  validator wasm_fdw_validator;
```

For debugging, you can make use of [`notice!` macros](https://docs.rs/pgrx/latest/pgrx/macro.notice.html) to print out statements while using your wrapper in `psql`.

## Criteria For Adding New FDW's

`wrappers`, like postgres core extensions, are designed to provide a base number of supported extensions in-tree with the ability to define additional extensions out-of-tree
using the `wrappers` framework. Because `wrappers` provides the ability to create new FDW's without them being in-tree we have a high bar for merging PR's that implement new FDW's.
At a base level the criteria for merging new FDW's includes:
1. It should be testable in an isolated CI environment, ideally locally without containers
2. The interface of the service that the new FDW is connecting to should be stable. If the protocol for the new foreign data source is subject to breaking changes often then we probably do not want to include it in-tree
3. Many users and supabase customers should be asking for this FDW connectivity
4. The functionality should not be duplicated with other extensions that supabase maintains. For example is the FDW merely connecting to a handful HTTP endpoints? Perhaps it would be better implemented as a `pg_net` function, perhaps packaged via `pg_tle`
5. The FDW should be a WASM FDW. No native FDW's will be accepted under any conditions until we hit the v1.0 release of `wrappers`

If you think that a new FDW does not match all of these criteria please do not raise a PR for it.
