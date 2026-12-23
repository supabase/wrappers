//! Statistics collection module for Foreign Data Wrappers.
//! This module provides functionality to track and report various metrics
//! about FDW usage and performance.

use pgrx::{
    JsonB, PgSubXactCallbackEvent, PgXactCallbackEvent, SubXactCallbackReceipt,
    XactCallbackReceipt, pg_sys::panic::CaughtError, prelude::*, register_subxact_callback,
    register_xact_callback,
};
use std::{cell::RefCell, collections::HashMap, fmt, panic::AssertUnwindSafe};
use supabase_wrappers::prelude::report_warning;

/// The name of the table storing FDW statistics
const WRAPPERS_STATS_TABLE_NAME: &str = "wrappers_fdw_stats";

/// Custom lock timeout for writing statistics
const WRAPPERS_STATS_LOCK_TIMEOUT: &str = "250ms";

/// Metrics that can be collected for FDWs
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq)]
pub(crate) enum Metric {
    /// Number of times the FDW has been created
    CreateTimes,
    /// Number of rows read from the foreign source
    RowsIn,
    /// Number of rows written to the foreign source
    RowsOut,
    /// Number of bytes read from the foreign source
    BytesIn,
    /// Number of bytes written to the foreign source
    BytesOut,
}

impl fmt::Display for Metric {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Metric::CreateTimes => write!(f, "create_times"),
            Metric::RowsIn => write!(f, "rows_in"),
            Metric::RowsOut => write!(f, "rows_out"),
            Metric::BytesIn => write!(f, "bytes_in"),
            Metric::BytesOut => write!(f, "bytes_out"),
        }
    }
}

#[derive(Default)]
struct TxnStats {
    // Metric pending stats
    numeric: HashMap<Metric, i64>,
    // Metadata changes
    metadata: Option<Option<JsonB>>,
}

impl TxnStats {
    fn merge(&mut self, child: TxnStats) {
        for (metric, value) in child.numeric {
            *self.numeric.entry(metric).or_insert(0) += value;
        }
        // Replace with child's metadata change completely
        if child.metadata.is_some() {
            self.metadata = child.metadata;
        }
    }
}

thread_local! {
    static TXN_STATS: RefCell<Vec<HashMap<String, TxnStats>>> =
        RefCell::new(vec![HashMap::new()]);
    // Saved (sub)xact callbacks so we can drop them explicitly.
    static TXN_CALLBACKS: RefCell<Option<TxnCallbacks>> = const { RefCell::new(None) };
    // Stats table info
    static STATS_TABLE: RefCell<Option<StatsTable>> = const { RefCell::new(None) };
}

/// The stats table info
struct StatsTable {
    /// Schema qualified table name
    name: String,
    /// Table oid
    table_oid: pg_sys::Oid,
    /// Table owner oid
    table_owner_oid: pg_sys::Oid,
}

/// Registered transaction and subtransaction callbacks.
struct TxnCallbacks {
    xact: Vec<XactCallbackReceipt>,
    subxact: Vec<SubXactCallbackReceipt>,
}

/// Increments a specific metric for the given FDW
///
/// # Arguments
/// * `fdw_name` - Name of the FDW
/// * `metric` - The metric to increment
/// * `inc` - The increment value
#[allow(dead_code)]
pub(crate) fn inc_stats(fdw_name: &str, metric: Metric, inc: i64) {
    if !check_stats_access() {
        return;
    }
    let txn_lvl = unsafe { pg_sys::GetCurrentTransactionNestLevel() } as usize;
    TXN_STATS.with_borrow_mut(|txn_stats| {
        // Grow the `txn_stats` stack to the current subtransaction level.
        if txn_lvl > txn_stats.len() {
            txn_stats.resize_with(txn_lvl, HashMap::new);
        }
        debug_assert_eq!(txn_stats.len(), txn_lvl);
        let fdw_txn_stats = txn_stats
            .last_mut()
            .unwrap()
            .entry(fdw_name.to_string())
            .or_default();
        *fdw_txn_stats.numeric.entry(metric).or_insert(0) += inc;
    });
    register_txn_callbacks();
}

/// Sets metadata for the specified FDW
///
/// # Arguments
/// * `fdw_name` - Name of the FDW
/// * `metadata` - JSON metadata to associate with the FDW
#[allow(dead_code)]
pub(crate) fn set_metadata(fdw_name: &str, metadata: Option<JsonB>) {
    if !check_stats_access() {
        return;
    }
    let txn_lvl = unsafe { pg_sys::GetCurrentTransactionNestLevel() } as usize;
    TXN_STATS.with_borrow_mut(|txn_stats| {
        // Grow the `txn_stats` stack to the current subtransaction level.
        if txn_lvl > txn_stats.len() {
            txn_stats.resize_with(txn_lvl, HashMap::new);
        }
        debug_assert_eq!(txn_stats.len(), txn_lvl);
        txn_stats
            .last_mut()
            .unwrap()
            .entry(fdw_name.to_string())
            .or_default()
            .metadata = Some(metadata);
    });
    register_txn_callbacks();
}

/// Checks that stats can be recorded in this transaction for the current user.
///
/// Returns `false` if stats should be skipped (read-only or SERIALIZABLE transaction, or no stats
/// table), and raises an error if the current user can't write the stats table.
fn check_stats_access() -> bool {
    if unsafe { pg_sys::XactReadOnly } {
        return false;
    }

    // Skip stats in SERIALIZABLE transactions. Writing the shared stats row can cause
    // serialization failures, in this commit or another session's, that the flush
    // can't catch.
    if unsafe { pg_sys::XactIsoLevel } == pg_sys::XACT_SERIALIZABLE as i32 {
        return false;
    }

    let cached_table_oid = STATS_TABLE.with_borrow(|t| t.as_ref().map(|t| t.table_oid));

    let (table_oid, new_stats_table) = match cached_table_oid {
        Some(table_oid) => (table_oid, None),
        None => match get_stats_table() {
            Ok(table) => (table.table_oid, Some(table)),
            Err(e) => {
                report_warning(format!("Failed to get stats table: {e}"));
                return false;
            }
        },
    };

    // Check that the current user has needed privileges on the stats table.
    for mode in [pg_sys::ACL_SELECT, pg_sys::ACL_INSERT, pg_sys::ACL_UPDATE] {
        unsafe {
            let res =
                pg_sys::pg_class_aclcheck(table_oid, pg_sys::GetUserId(), mode as pg_sys::AclMode);
            if res != pg_sys::AclResult::ACLCHECK_OK {
                pg_sys::aclcheck_error(
                    res,
                    pg_sys::ObjectType::OBJECT_TABLE,
                    c"wrappers_fdw_stats".as_ptr(),
                );
            }
        }
    }

    if new_stats_table.is_some() {
        STATS_TABLE.set(new_stats_table);
    }

    true
}

/// Retrieves metadata for the specified FDW
///
/// # Arguments
/// * `fdw_name` - Name of the FDW
///
/// # Returns
/// Optional JSON metadata associated with the FDW
#[allow(dead_code)]
pub(crate) fn get_metadata(fdw_name: &str) -> Option<JsonB> {
    let metadata = TXN_STATS.with_borrow(|txn_stats| {
        for txn_stats_lvl in txn_stats.iter().rev() {
            let Some(fdw_txn_stats) = txn_stats_lvl.get(fdw_name) else {
                continue;
            };
            match &fdw_txn_stats.metadata {
                // Metadata was not changed at this level, check the outer one.
                None => continue,
                // Metadata was set to NULL.
                Some(None) => return Some(None),
                // Metadata was set to new value.
                Some(Some(j)) => return Some(Some(JsonB(j.0.clone()))),
            }
        }
        None
    });

    if let Some(value) = metadata {
        return value;
    }

    let stats_table = match get_stats_table() {
        Ok(table) => table,
        Err(e) => {
            report_warning(format!("Failed to get stats table: {e}"));
            return None;
        }
    };

    let sql = format!(
        "select metadata from {} where fdw_name operator(pg_catalog.=) $1",
        stats_table.name
    );

    match Spi::get_one_with_args(&sql, &[fdw_name.into()]) {
        Ok(metadata) => metadata,
        Err(spi::SpiError::InvalidPosition) => None,
        Err(e) => {
            report_warning(format!("Failed to get metadata: {e}"));
            None
        }
    }
}

/// Registers the transaction and subtransaction callbacks, once per transaction.
fn register_txn_callbacks() {
    // Callbacks already registered, do nothing
    if TXN_CALLBACKS.with_borrow(Option::is_some) {
        return;
    }

    // Drops the pending stats and unregisters the transaction callbacks.
    let reset_txn_stats = || {
        TXN_STATS.replace(vec![HashMap::new()]);
        STATS_TABLE.set(None);
        if let Some(callbacks) = TXN_CALLBACKS.take() {
            callbacks
                .xact
                .into_iter()
                .for_each(XactCallbackReceipt::unregister_callback);
            callbacks
                .subxact
                .into_iter()
                .for_each(SubXactCallbackReceipt::unregister_callback);
        }
    };

    let flush_on_commit = move || {
        let txn_stats: Vec<HashMap<String, TxnStats>> = TXN_STATS.replace(vec![HashMap::new()]);
        if let Some(stats_table) = STATS_TABLE.take() {
            flush_txn_stats(txn_stats, stats_table);
        }
        reset_txn_stats();
    };

    let start_subxact_level = |_, _| {
        let txn_lvl = unsafe { pg_sys::GetCurrentTransactionNestLevel() } as usize;
        TXN_STATS.with_borrow_mut(|txn_stats| {
            debug_assert_eq!(txn_stats.len() + 1, txn_lvl);
            txn_stats.resize_with(txn_lvl, HashMap::new);
        });
    };

    let merge_subxact_level = |_, _| {
        let txn_lvl = unsafe { pg_sys::GetCurrentTransactionNestLevel() } as usize;
        TXN_STATS.with_borrow_mut(|txn_stats| {
            debug_assert_eq!(txn_stats.len(), txn_lvl);
            let child = txn_stats.pop().unwrap();
            let parent = txn_stats.last_mut().unwrap();
            for (fdw_name, child_stats) in child {
                parent.entry(fdw_name).or_default().merge(child_stats);
            }
        });
    };

    let drop_subxact_level = |_, _| {
        let txn_lvl = unsafe { pg_sys::GetCurrentTransactionNestLevel() } as usize;
        TXN_STATS.with_borrow_mut(|txn_stats| {
            debug_assert_eq!(txn_stats.len(), txn_lvl);
            txn_stats.pop();
        })
    };

    let callbacks = TxnCallbacks {
        xact: vec![
            register_xact_callback(PgXactCallbackEvent::PreCommit, flush_on_commit),
            // Prepared transactions can't be handled, so their stats are dropped.
            register_xact_callback(PgXactCallbackEvent::PrePrepare, reset_txn_stats),
            register_xact_callback(PgXactCallbackEvent::Abort, reset_txn_stats),
        ],
        subxact: vec![
            register_subxact_callback(PgSubXactCallbackEvent::StartSub, start_subxact_level),
            register_subxact_callback(PgSubXactCallbackEvent::CommitSub, merge_subxact_level),
            register_subxact_callback(PgSubXactCallbackEvent::AbortSub, drop_subxact_level),
        ],
    };

    TXN_CALLBACKS.set(Some(callbacks));
}

/// Writes the buffered stats in a subtransaction. If the write fails, the error is
/// reported as a warning and the stats are dropped, so the commit still succeeds. A
/// query cancel is re-raised, so the commit is cancelled.
fn flush_txn_stats(txn_stats: Vec<HashMap<String, TxnStats>>, stats_table: StatsTable) {
    let top_txn_stats = txn_stats.into_iter().next().unwrap_or_default();

    if top_txn_stats.is_empty() {
        return;
    }

    let memory_context = unsafe { pg_sys::CurrentMemoryContext };
    let resource_owner = unsafe { pg_sys::CurrentResourceOwner };

    unsafe { pg_sys::BeginInternalSubTransaction(std::ptr::null()) };

    // Run the write in a subtransaction, so a possible failure rolls back only the stats
    // write and not the user transaction.
    let result = PgTryBuilder::new(AssertUnwindSafe(|| {
        write_txn_stats(top_txn_stats, stats_table);
        unsafe { pg_sys::ReleaseCurrentSubTransaction() };
        Ok(())
    }))
    .catch_others(|error| {
        unsafe {
            pg_sys::FlushErrorState();
            pg_sys::RollbackAndReleaseCurrentSubTransaction();
        }
        Err(match error {
            CaughtError::PostgresError(e) | CaughtError::ErrorReport(e) => Box::new(e),
            CaughtError::RustPanic { ereport, .. } => Box::new(ereport),
        })
    })
    .execute();

    unsafe {
        pg_sys::CurrentMemoryContext = memory_context;
        pg_sys::CurrentResourceOwner = resource_owner;
    }

    if let Err(e) = result {
        if e.sql_error_code() == PgSqlErrorCode::ERRCODE_QUERY_CANCELED {
            // Raise it as a new error, the original one has already been flushed.
            CaughtError::ErrorReport(*e).rethrow();
        }
        report_warning(format!("Failed to write FDW stats: {}", e.message()));
    }
}

/// Writes the buffered stats during the transaction (counters and metadata) to the table.
fn write_txn_stats(top_txn_stats: HashMap<String, TxnStats>, stats_table: StatsTable) {
    let mut top_txn_stats_vec: Vec<(String, TxnStats)> = top_txn_stats.into_iter().collect();

    // Checked again here, the transaction can turn read-only after the stats were recorded
    if unsafe { pg_sys::XactReadOnly } {
        return;
    }

    // Sort by FDW name so we iterate stats in same order from all backends.
    top_txn_stats_vec.sort_by(|a, b| a.0.cmp(&b.0));

    let _guard = TxnStatsWriteGuard::new(stats_table.table_owner_oid);

    // The table can be dropped, renamed or recreated after the stats were recorded
    let stats_table = match get_stats_table() {
        Ok(table) if table.table_oid == stats_table.table_oid => table.name,
        _ => {
            report_warning("Failed to write FDW stats: the stats table has changed");
            return;
        }
    };

    for (fdw_name, fdw_txn_stats) in top_txn_stats_vec {
        for (metric, value) in fdw_txn_stats.numeric {
            let sql = format!(
                "insert into {stats_table} as s (fdw_name, {metric}) values($1, $2)
            on conflict(fdw_name)
            do update set
                {metric} = coalesce(s.{metric}, 0) + excluded.{metric},
                updated_at = timezone('utc'::text, now())"
            );
            if let Err(e) = Spi::run_with_args(&sql, &[fdw_name.as_str().into(), value.into()]) {
                report_warning(format!("Failed to increment stats: {e}"));
            }
        }

        if let Some(metadata) = fdw_txn_stats.metadata {
            let sql = format!(
                "insert into {stats_table} as s (fdw_name, metadata) values($1, $2)
                on conflict(fdw_name)
                do update set
                    metadata = $2,
                    updated_at = timezone('utc'::text, now())"
            );
            if let Err(err) = Spi::run_with_args(&sql, &[fdw_name.as_str().into(), metadata.into()])
            {
                report_warning(format!("Failed to set metadata: {err}"));
            }
        }
    }
}

/// RAII guard with the environment needed to write the stats, restored when dropped:
///
/// - an active snapshot, for the SPI calls
/// - the stats table owner as the current user. The caller's permission to write was already
///   checked when the stats were recorded.
/// - a `search_path` limited to system schemas.
/// - a short `lock_timeout`, so a locked stats row doesn't stall the commit
struct TxnStatsWriteGuard {
    saved_user_oid: pg_sys::Oid,
    saved_sec_context: i32,
    current_guc_nest_level: i32,
}

impl TxnStatsWriteGuard {
    fn new(table_owner_oid: pg_sys::Oid) -> Self {
        let mut saved_user_oid = pg_sys::InvalidOid;
        let mut saved_sec_context = 0;
        unsafe {
            pg_sys::PushActiveSnapshot(pg_sys::GetTransactionSnapshot());
            pg_sys::GetUserIdAndSecContext(&mut saved_user_oid, &mut saved_sec_context);
            pg_sys::SetUserIdAndSecContext(
                table_owner_oid,
                saved_sec_context
                    | pg_sys::SECURITY_LOCAL_USERID_CHANGE as i32
                    | pg_sys::SECURITY_RESTRICTED_OPERATION as i32,
            );
        }
        let current_guc_nest_level = unsafe { pg_sys::NewGUCNestLevel() };
        let guard = Self {
            saved_user_oid,
            saved_sec_context,
            current_guc_nest_level,
        };

        // Explicitly set `search_path` and `lock_timeout`.
        let sql = format!(
            "set local search_path = pg_catalog, pg_temp;
             set local lock_timeout = '{WRAPPERS_STATS_LOCK_TIMEOUT}'"
        );

        if let Err(e) = Spi::run(&sql) {
            // Writing without these settings is not safe
            error!("failed to set up the stats write: {e}");
        }

        guard
    }
}

impl Drop for TxnStatsWriteGuard {
    fn drop(&mut self) {
        unsafe {
            pg_sys::AtEOXact_GUC(true, self.current_guc_nest_level);
            pg_sys::SetUserIdAndSecContext(self.saved_user_oid, self.saved_sec_context);
            pg_sys::PopActiveSnapshot();
        }
    }
}

/// Returns the statistics table name, oid and owner.
fn get_stats_table() -> Result<StatsTable, &'static str> {
    // Everything is schema qualified, this runs with the caller's `search_path` and the returned
    // name is later used in SQL run as the table owner.
    let sql = format!(
        "select pg_catalog.quote_ident(n.nspname) operator(pg_catalog.||) '.{WRAPPERS_STATS_TABLE_NAME}',
             c.oid as table_oid, c.relowner as table_owner_oid
         from pg_catalog.pg_extension e
         join pg_catalog.pg_namespace n on n.oid operator(pg_catalog.=) e.extnamespace
         join pg_catalog.pg_class c
           on c.relnamespace operator(pg_catalog.=) n.oid
           and c.relname operator(pg_catalog.=) '{WRAPPERS_STATS_TABLE_NAME}'
         where e.extname operator(pg_catalog.=) 'wrappers'"
    );

    Spi::connect(|client| {
        let row = client
            .select(&sql, Some(1), &[])
            .map_err(|_| "failed to look up the stats table")?
            .first();
        match (row.get::<String>(1), row.get(2), row.get(3)) {
            (Ok(Some(name)), Ok(Some(table_oid)), Ok(Some(table_owner_oid))) => Ok(StatsTable {
                name,
                table_oid,
                table_owner_oid,
            }),
            _ => Err("wrappers extension or fdw stats table not found"),
        }
    })
}

#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod tests {
    use super::{Metric, get_metadata, inc_stats, set_metadata};
    use pgrx::{JsonB, pg_extern, pg_test};

    /// SQL function that calls `inc_stats`, so `txn_tests` can call it from a client session.
    #[pg_extern]
    fn _test_inc_stats(fdw_name: &str, metric: &str, inc: i64) {
        let metric = match metric {
            "create_times" => Metric::CreateTimes,
            "rows_in" => Metric::RowsIn,
            "rows_out" => Metric::RowsOut,
            "bytes_in" => Metric::BytesIn,
            "bytes_out" => Metric::BytesOut,
            _ => panic!("unknown metric {metric}"),
        };
        inc_stats(fdw_name, metric, inc);
    }

    /// SQL function that calls `set_metadata`, so `txn_tests` can call it from a client session.
    #[pg_extern]
    fn _test_set_metadata(fdw_name: &str, metadata: Option<JsonB>) {
        set_metadata(fdw_name, metadata);
    }

    /// SQL function that calls `get_metadata`, so `txn_tests` can call it from a client session.
    #[pg_extern]
    fn _test_get_metadata(fdw_name: &str) -> Option<JsonB> {
        get_metadata(fdw_name)
    }

    /// Empty test used to start the pgrx test instance, see `txn_tests::session`.
    #[pg_test]
    fn stats_empty_test() {}
}

#[cfg(test)]
mod txn_tests {
    use postgres::Client;
    use std::sync::{Mutex, MutexGuard};

    /// Tests that lock the stats table or change its triggers take turns, otherwise other tests
    /// can hit the lock timeout and lose their stats.
    fn lock_stats_table() -> MutexGuard<'static, ()> {
        static LOCK: Mutex<()> = Mutex::new(());
        LOCK.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Opens a new session backend
    fn session() -> Client {
        pgrx_tests::run_test(
            "stats_empty_test",
            None,
            crate::pg_test::postgresql_conf_options(),
        )
        .unwrap();
        pgrx_tests::client().unwrap().0
    }

    /// Opens a session in a new database, for tests that would break the ones running in parallel.
    fn separate_database_session(dbname: &str) -> Client {
        let mut client = session();
        client
            .batch_execute(&format!("drop database if exists {dbname} with (force)"))
            .unwrap();
        client
            .batch_execute(&format!("create database {dbname}"))
            .unwrap();
        let row = client
            .query_one("select current_setting('port'), current_user::text", &[])
            .unwrap();
        let (port, user): (String, String) = (row.get(0), row.get(1));

        let mut client = postgres::Config::new()
            .host("localhost")
            .port(port.parse().unwrap())
            .user(&user)
            .dbname(dbname)
            .connect(postgres::NoTls)
            .unwrap();
        client.batch_execute("create extension wrappers").unwrap();
        client
    }

    /// Helper function to increments the metric.
    fn inc(client: &mut Client, fdw: &str, metric: &str, n: i64) {
        client
            .execute(
                "select tests._test_inc_stats($1, $2, $3)",
                &[&fdw, &metric, &n],
            )
            .unwrap();
    }

    /// Helper function to sets the metadata, `None` for NULL.
    fn set_metadata(client: &mut Client, fdw: &str, metadata: Option<&str>) {
        client
            .execute(
                "select tests._test_set_metadata($1, $2::text::jsonb)",
                &[&fdw, &metadata],
            )
            .unwrap();
    }

    /// Reads the metadata.
    fn get_metadata(client: &mut Client, fdw: &str) -> Option<String> {
        client
            .query_one("select tests._test_get_metadata($1)::text", &[&fdw])
            .unwrap()
            .get(0)
    }

    /// Reads the value of a metric.
    fn fdw_stat_for_metric(fdw: &str, column: &str) -> Option<i64> {
        session()
            .query_opt(
                &format!("select {column} from wrappers_fdw_stats where fdw_name = $1"),
                &[&fdw],
            )
            .unwrap()
            .and_then(|row| row.get(0))
    }

    #[test]
    fn stats_commit_adds_and_rollback_discards() {
        let fdw = "commit";
        let mut client = session();

        client.batch_execute("begin").unwrap();
        inc(&mut client, fdw, "rows_in", 5);
        inc(&mut client, fdw, "rows_in", 2);
        inc(&mut client, fdw, "bytes_in", 10);
        client.batch_execute("commit").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(7));
        assert_eq!(fdw_stat_for_metric(fdw, "bytes_in"), Some(10));

        client.batch_execute("begin").unwrap();
        inc(&mut client, fdw, "rows_in", 100);
        client.batch_execute("rollback").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(7));

        client.batch_execute("begin").unwrap();
        inc(&mut client, fdw, "rows_in", 1);
        client.batch_execute("commit").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(8));
    }

    #[test]
    fn stats_autocommit_statement() {
        let fdw = "autocommit";
        let mut client = session();

        inc(&mut client, fdw, "rows_out", 3);

        assert_eq!(fdw_stat_for_metric(fdw, "rows_out"), Some(3));
    }

    #[test]
    fn stats_read_only_transaction_writes_nothing() {
        let fdw = "read_only";
        let mut client = session();

        client.batch_execute("begin read only").unwrap();
        inc(&mut client, fdw, "rows_in", 5);
        client.batch_execute("commit").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), None);

        // Skipping the write must not stop later transactions from writing
        inc(&mut client, fdw, "rows_in", 3);

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(3));
    }

    #[test]
    fn stats_metadata_commit_and_rollback() {
        let fdw = "metadata";
        let mut client = session();

        set_metadata(&mut client, fdw, Some("{\"x\": 1}"));

        assert_eq!(
            get_metadata(&mut client, fdw).as_deref(),
            Some("{\"x\": 1}")
        );

        client.batch_execute("begin").unwrap();
        set_metadata(&mut client, fdw, Some("{\"y\": 2}"));
        client.batch_execute("rollback").unwrap();

        assert_eq!(
            get_metadata(&mut client, fdw).as_deref(),
            Some("{\"x\": 1}")
        );

        // Commit stores a NULL metadata too
        set_metadata(&mut client, fdw, None);

        assert_eq!(get_metadata(&mut client, fdw), None);
    }

    /// Metadata set in a transaction is visible to later reads in the same
    /// transaction, including NULL, hiding the committed table value.
    #[test]
    fn stats_metadata_read_your_writes() {
        let fdw = "read_your_writes";
        let mut client = session();

        set_metadata(&mut client, fdw, Some("{\"x\": 1}"));

        client.batch_execute("begin").unwrap();
        set_metadata(&mut client, fdw, Some("{\"y\": 2}"));

        assert_eq!(
            get_metadata(&mut client, fdw).as_deref(),
            Some("{\"y\": 2}")
        );

        set_metadata(&mut client, fdw, None);
        assert_eq!(get_metadata(&mut client, fdw), None);

        client.batch_execute("rollback").unwrap();

        assert_eq!(
            get_metadata(&mut client, fdw).as_deref(),
            Some("{\"x\": 1}")
        );
    }

    /// Releasing a savepoint merges its stats into the parent transaction,
    /// rolling back to it discards only its own.
    #[test]
    fn stats_savepoint_release_and_rollback_to() {
        let fdw = "savepoint";
        let mut client = session();

        client.batch_execute("begin").unwrap();
        inc(&mut client, fdw, "rows_in", 1);
        client.batch_execute("savepoint s1").unwrap();
        inc(&mut client, fdw, "rows_in", 10);
        client.batch_execute("release s1").unwrap();
        inc(&mut client, fdw, "rows_in", 100);
        client.batch_execute("savepoint s2").unwrap();
        inc(&mut client, fdw, "rows_in", 1000);
        client.batch_execute("rollback to s2").unwrap();
        client.batch_execute("commit").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(111));
    }

    /// The first stats of a transaction can be recorded inside a nested
    /// savepoint, and a nested savepoint released with its parent still
    /// reaches the top level.
    #[test]
    fn stats_nested_savepoints() {
        let fdw = "nested";
        let mut client = session();

        client.batch_execute("begin").unwrap();
        client.batch_execute("savepoint a").unwrap();
        // First stats of the transaction, recorded two levels down
        client.batch_execute("savepoint b").unwrap();
        inc(&mut client, fdw, "rows_in", 1);
        client.batch_execute("rollback to b").unwrap();
        inc(&mut client, fdw, "rows_in", 10);
        client.batch_execute("release a").unwrap();
        client.batch_execute("commit").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(10));
    }

    /// A rolled back savepoint with the only stats of the transaction writes
    /// nothing, and the session still records stats afterwards.
    #[test]
    fn stats_rolled_back_savepoint_writes_nothing() {
        let fdw = "savepoint_only";
        let mut client = session();

        client.batch_execute("begin").unwrap();
        client.batch_execute("savepoint s").unwrap();
        inc(&mut client, fdw, "rows_in", 5);
        client.batch_execute("rollback to s").unwrap();
        client.batch_execute("commit").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), None);

        inc(&mut client, fdw, "rows_in", 2);

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(2));
    }

    /// Metadata set in a savepoint replaces the parent's when released and
    /// is dropped when rolled back, including NULL.
    #[test]
    fn stats_metadata_savepoints() {
        let fdw = "metadata_savepoint";
        let mut client = session();

        client.batch_execute("begin").unwrap();
        set_metadata(&mut client, fdw, Some("{\"a\": 1}"));

        client.batch_execute("savepoint s1").unwrap();
        set_metadata(&mut client, fdw, Some("{\"b\": 2}"));

        assert_eq!(
            get_metadata(&mut client, fdw).as_deref(),
            Some("{\"b\": 2}")
        );

        client.batch_execute("rollback to s1").unwrap();

        assert_eq!(
            get_metadata(&mut client, fdw).as_deref(),
            Some("{\"a\": 1}")
        );

        client.batch_execute("savepoint s2").unwrap();
        set_metadata(&mut client, fdw, None);
        client.batch_execute("release s2").unwrap();

        assert_eq!(get_metadata(&mut client, fdw), None);

        client.batch_execute("commit").unwrap();

        assert_eq!(get_metadata(&mut client, fdw), None);
    }

    /// Stats are written only at commit: other sessions don't see pending ones.
    #[test]
    fn stats_are_written_at_commit() {
        let fdw = "deferred";
        let mut a = session();

        inc(&mut a, fdw, "rows_in", 1);

        a.batch_execute("begin").unwrap();
        inc(&mut a, fdw, "rows_in", 5);

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(1));

        a.batch_execute("commit").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(6));
    }

    /// A session with stats pending in an open transaction must not block other
    /// sessions updating the same FDW's stats.
    #[test]
    fn stats_inc_does_not_block_other_sessions() {
        let fdw = "lock_inc";
        let mut a = session();
        let mut b = session();

        a.batch_execute("begin").unwrap();
        inc(&mut a, fdw, "rows_in", 1);

        b.batch_execute("set lock_timeout = '1s'").unwrap();
        inc(&mut b, fdw, "rows_in", 2);

        a.batch_execute("commit").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(3));
    }

    /// Same as `stats_inc_does_not_block_other_sessions`, for metadata.
    #[test]
    fn stats_set_metadata_does_not_block_other_sessions() {
        let fdw = "lock_metadata";
        let mut a = session();
        let mut b = session();

        a.batch_execute("begin").unwrap();
        set_metadata(&mut a, fdw, Some("{\"a\": 1}"));

        b.batch_execute("set lock_timeout = '1s'").unwrap();
        set_metadata(&mut b, fdw, Some("{\"b\": 2}"));

        a.batch_execute("commit").unwrap();

        assert_eq!(get_metadata(&mut b, fdw).as_deref(), Some("{\"a\": 1}"));
    }

    /// A prepared transaction's stats are dropped, and the transaction right
    /// after it in the same session still records stats correctly through
    /// savepoints.
    #[test]
    fn stats_prepared_transaction() {
        let fdw = "prepared";
        let mut client = session();

        client.batch_execute("begin").unwrap();
        inc(&mut client, fdw, "rows_in", 1);
        client
            .batch_execute("prepare transaction 'stats_prepared'")
            .unwrap();

        client.batch_execute("begin").unwrap();
        inc(&mut client, fdw, "rows_in", 10);
        client.batch_execute("savepoint s").unwrap();
        inc(&mut client, fdw, "rows_in", 100);
        client.batch_execute("release s").unwrap();
        client.batch_execute("commit").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(110));

        client
            .batch_execute("commit prepared 'stats_prepared'")
            .unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(110));
    }

    /// A role without privileges on the stats table can record stats through a
    /// `SECURITY DEFINER` function.
    #[test]
    fn stats_security_definer_caller_writes_stats() {
        let fdw = "definer";
        let mut client = session();

        // Clean up what a previous run may have left behind
        client
            .batch_execute(
                "drop function if exists tests._test_definer_inc();
                 drop owned by stats_no_priv;
                 drop role if exists stats_no_priv;",
            )
            .ok();

        client
            .batch_execute(
                "create role stats_no_priv;
                 create function tests._test_definer_inc() returns void
                   language sql security definer
                   as $$ select tests._test_inc_stats('definer', 'rows_in', 4) $$;
                 grant usage on schema tests to stats_no_priv;
                 grant execute on function tests._test_definer_inc() to stats_no_priv;",
            )
            .unwrap();

        client
            .batch_execute(
                "set role stats_no_priv;
                 begin;
                 select tests._test_definer_inc();
                 commit;
                 reset role;",
            )
            .unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(4));
    }

    /// A `REPEATABLE READ` transaction records its stats.
    #[test]
    fn stats_repeatable_read_writes_stats() {
        let fdw = "repeatable_read";
        let mut client = session();

        client
            .batch_execute("begin isolation level repeatable read")
            .unwrap();
        inc(&mut client, fdw, "rows_in", 5);
        client.batch_execute("commit").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(5));
    }

    /// A `REPEATABLE READ` transaction whose stats row was updated by another
    /// session still commits; only its stats are dropped.
    #[test]
    fn stats_repeatable_read_conflict_commits() {
        let fdw = "repeatable_read_conflict";
        let mut a = session();
        let mut b = session();

        inc(&mut a, fdw, "rows_in", 1);

        a.batch_execute("begin isolation level repeatable read")
            .unwrap();
        inc(&mut a, fdw, "rows_in", 10);

        inc(&mut b, fdw, "rows_in", 2);

        a.batch_execute("commit").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(3));
    }

    /// A `SERIALIZABLE` transaction records no stats.
    #[test]
    fn stats_serializable_skips_stats() {
        let fdw = "serializable";
        let mut client = session();

        client
            .batch_execute("begin isolation level serializable")
            .unwrap();
        inc(&mut client, fdw, "rows_in", 5);
        client.batch_execute("commit").unwrap();

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), None);
    }

    /// An error while writing the stats doesn't fail the commit; the user's
    /// changes are kept and the stats are dropped.
    #[test]
    fn stats_write_error_commits() {
        let _lock = lock_stats_table();
        let fdw = "write_error";
        let mut client = session();

        client
            .batch_execute(
                "create or replace function tests._test_stats_error() returns trigger
                   language plpgsql as $$ begin raise exception 'stats write failed'; end $$;
                 drop trigger if exists _test_stats_error on wrappers_fdw_stats;
                 create trigger _test_stats_error before insert or update on wrappers_fdw_stats
                   for each row when (new.fdw_name = 'write_error')
                   execute function tests._test_stats_error();
                 create table if not exists tests._test_user_data (id int);
                 truncate tests._test_user_data;",
            )
            .unwrap();

        client.batch_execute("begin").unwrap();
        client
            .batch_execute("insert into tests._test_user_data values (1)")
            .unwrap();
        inc(&mut client, fdw, "rows_in", 5);
        client.batch_execute("commit").unwrap();

        let user_rows: i64 = client
            .query_one("select count(*) from tests._test_user_data", &[])
            .unwrap()
            .get(0);
        assert_eq!(user_rows, 1);
        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), None);

        // Stats are written again in the next transaction once the error is gone
        client
            .batch_execute("drop trigger _test_stats_error on wrappers_fdw_stats")
            .unwrap();
        inc(&mut client, fdw, "rows_in", 2);
        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(2));
    }

    /// A stats row locked by another session must not stall the commit; the
    /// stats are dropped instead.
    #[test]
    fn stats_locked_row_does_not_stall_commit() {
        let _lock = lock_stats_table();
        let fdw = "locked_row";
        let mut a = session();
        let mut b = session();

        inc(&mut a, fdw, "rows_in", 1);
        a.batch_execute("begin").unwrap();
        a.execute(
            "select 1 from wrappers_fdw_stats where fdw_name = $1 for update",
            &[&fdw],
        )
        .unwrap();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            inc(&mut b, fdw, "rows_in", 2);
            done_tx.send(()).unwrap();
        });
        let done = done_rx.recv_timeout(std::time::Duration::from_secs(10));

        // Release the lock before asserting, so a blocked writer can finish
        a.batch_execute("rollback").unwrap();
        writer.join().unwrap();

        assert!(done.is_ok(), "commit waited on the locked stats row");
        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(1));
    }

    /// A cancel request received while writing the stats cancels the commit.
    #[test]
    fn stats_query_canceled_aborts_commit() {
        let _lock = lock_stats_table();
        let fdw = "canceled";
        let mut client = session();

        client
            .batch_execute(
                "create or replace function tests._test_stats_cancel() returns trigger
                   language plpgsql as $$ begin
                     raise exception 'canceled' using errcode = 'query_canceled';
                   end $$;
                 drop trigger if exists _test_stats_cancel on wrappers_fdw_stats;
                 create trigger _test_stats_cancel before insert or update on wrappers_fdw_stats
                   for each row when (new.fdw_name = 'canceled')
                   execute function tests._test_stats_cancel();",
            )
            .unwrap();

        client.batch_execute("begin").unwrap();
        inc(&mut client, fdw, "rows_in", 5);
        let error = client.batch_execute("commit").unwrap_err();
        assert_eq!(
            error.code(),
            Some(&postgres::error::SqlState::QUERY_CANCELED)
        );

        // The session still records stats afterwards
        client
            .batch_execute("drop trigger _test_stats_cancel on wrappers_fdw_stats")
            .unwrap();
        inc(&mut client, fdw, "rows_in", 2);
        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(2));
    }

    /// Recording stats while the stats are being written doesn't stop the session
    /// from recording stats afterwards.
    #[test]
    fn stats_recorded_during_flush() {
        let _lock = lock_stats_table();
        let fdw = "reentrant";
        let mut client = session();

        client
            .batch_execute(
                "create or replace function tests._test_stats_reenter() returns trigger
                   language plpgsql as $$ begin
                     perform tests._test_inc_stats('reentrant_inner', 'rows_in', 1);
                     return new;
                   end $$;
                 drop trigger if exists _test_stats_reenter on wrappers_fdw_stats;
                 create trigger _test_stats_reenter before insert or update on wrappers_fdw_stats
                   for each row when (new.fdw_name = 'reentrant')
                   execute function tests._test_stats_reenter();",
            )
            .unwrap();

        inc(&mut client, fdw, "rows_in", 1);
        inc(&mut client, fdw, "rows_in", 2);

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(3));
        // Stats recorded during the write are dropped, not written with the next transaction
        assert_eq!(fdw_stat_for_metric("reentrant_inner", "rows_in"), None);
    }

    /// Nothing is written if the stats table was replaced after the stats were recorded.
    #[test]
    fn stats_replaced_table_writes_nothing() {
        let fdw = "replaced_table";
        let mut client = separate_database_session("stats_replaced_table");

        client.batch_execute("begin").unwrap();
        inc(&mut client, fdw, "rows_in", 5);
        client
            .batch_execute(
                "alter table wrappers_fdw_stats rename to wrappers_fdw_stats_old;
                 create table wrappers_fdw_stats (like wrappers_fdw_stats_old including all);
                 commit;",
            )
            .unwrap();

        let rows: i64 = client
            .query_one(
                "select (select count(*) from wrappers_fdw_stats)
                      + (select count(*) from wrappers_fdw_stats_old)",
                &[],
            )
            .unwrap()
            .get(0);
        assert_eq!(rows, 0);

        // The next transaction writes to the new table
        inc(&mut client, fdw, "rows_in", 2);
        let rows_in: i64 = client
            .query_one(
                "select rows_in from wrappers_fdw_stats where fdw_name = $1",
                &[&fdw],
            )
            .unwrap()
            .get(0);
        assert_eq!(rows_in, 2);
    }

    /// Functions found through the caller's `search_path` are never used to write the stats.
    #[test]
    fn stats_ignore_caller_search_path() {
        let fdw = "search_path";
        let mut client = session();

        client
            .batch_execute(
                "drop schema if exists _test_custom_schema cascade;
                 create schema _test_custom_schema;
                 create function _test_custom_schema.quote_ident(name) returns text
                   language plpgsql as $$ begin raise exception 'hijacked quote_ident'; end $$;
                 create function _test_custom_schema.now() returns timestamptz
                   language plpgsql as $$ begin raise exception 'hijacked now'; end $$;
                 set search_path = _test_custom_schema, pg_catalog;",
            )
            .unwrap();

        inc(&mut client, fdw, "rows_in", 1);
        inc(&mut client, fdw, "rows_in", 2);

        assert_eq!(fdw_stat_for_metric(fdw, "rows_in"), Some(3));

        // The caller's `search_path` is restored after the write
        let search_path: String = client.query_one("show search_path", &[]).unwrap().get(0);
        assert_eq!(search_path, "_test_custom_schema, pg_catalog");
    }
}
