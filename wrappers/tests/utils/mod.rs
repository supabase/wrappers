//! Helpers for the WireMock mock tests of FDWs

#![allow(dead_code)]

use postgres::{Client, NoTls};
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::{LazyLock, Mutex, Once};

/// Base URI of WireMock defined in `WIREMOCK_URI`
pub static WIREMOCK_URI: LazyLock<String> =
    LazyLock::new(|| std::env::var("WIREMOCK_URI").expect("WIREMOCK_URI not set"));

/// URL of a path on WireMock
pub fn wiremock_url(path: &str) -> String {
    format!("{}/{path}", *WIREMOCK_URI)
}

/// Connects to the test database given in `WRAPPERS_MOCK_DB_CONNECTION_INFO`.
/// Set `statement_timeout=30s`.
pub fn connect() -> Client {
    let url = std::env::var("WRAPPERS_MOCK_DB_CONNECTION_INFO").expect(
        "WRAPPERS_MOCK_DB_CONNECTION_INFO must be set to a libpq connection string, \
         e.g. \"host=localhost port=28815 user=$USER dbname=postgres\"",
    );
    let mut client = Client::connect(&url, NoTls)
        .unwrap_or_else(|e| panic!("cannot connect to WRAPPERS_MOCK_DB_CONNECTION_INFO: {e}"));
    client
        .batch_execute("set statement_timeout = '30s'")
        .expect("set statement_timeout");
    client
}

/// Verify that WireMock service is running
pub fn require_wiremock() {
    let url = format!("{}/__admin/health", *WIREMOCK_URI);
    if let Err(e) = ureq::get(&url).call() {
        panic!(
            "WireMock is not running at {url} ({e}); start it with \
             `docker compose -f wrappers/.ci/docker-compose-wiremock.yaml up -d`"
        );
    }
}

/// Creates the `wrappers` extension once per test binary.
pub fn create_wrappers_extension() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        connect()
            .batch_execute("create extension if not exists wrappers")
            .expect("create extension wrappers")
    });
}

/// Creates foreign data wrapper `fdw` with the `{fdw}_handler` and `{fdw}_validator`
/// functions.
pub fn create_foreign_data_wrapper(fdw: &str) {
    static CREATED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Default::default);
    let mut created = CREATED.lock().unwrap();
    if created.insert(fdw.to_owned()) {
        connect()
            .batch_execute(&format!(
                "do $$ begin
                   if not exists (select from pg_foreign_data_wrapper where fdwname = '{fdw}') then
                     create foreign data wrapper {fdw}
                       handler {fdw}_handler validator {fdw}_validator;
                   end if;
                 end $$"
            ))
            .unwrap_or_else(|e| panic!("create foreign data wrapper {fdw}: {e}"));
    }
}

/// Runs `sql`, which must fail, and returns the error message.
pub fn expect_error(client: &mut Client, sql: &str) -> String {
    let err = client
        .batch_execute(sql)
        .expect_err(&format!("expected an error from: {sql}"));
    err.as_db_error()
        .map(|e| e.message().to_owned())
        .unwrap_or_else(|| err.to_string())
}

/// `file://` URL of the release build of Wasm FDW package `pkg`.
pub fn wasm_package_url(pkg: &str) -> String {
    let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let target_dir =
        workspace_root.join(std::env::var_os("CARGO_TARGET_DIR").unwrap_or("target".into()));
    let path = target_dir.join(format!("wasm32-unknown-unknown/release/{pkg}.wasm"));
    let path = path.canonicalize().unwrap_or_else(|e| {
        panic!(
            "{}: {e}; build it with `cargo component build --release --target wasm32-unknown-unknown -p {pkg}`",
            path.display()
        )
    });
    format!("file://{}", path.display())
}
