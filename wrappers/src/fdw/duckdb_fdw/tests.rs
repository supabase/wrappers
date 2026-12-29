#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod tests {
    #[cfg(test)]
    use crate::unresponsive_server::UnresponsiveServer;
    use pgrx::prelude::*;
    use serde_json::json;
    use std::str::FromStr;

    #[pg_test]
    fn duckdb_smoketest() {
        Spi::connect_mut(|c| {
            c.update(
                r#"CREATE FOREIGN DATA WRAPPER duckdb_wrapper
                     HANDLER duckdb_fdw_handler VALIDATOR duckdb_fdw_validator"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE SERVER duckdb_server_s3
                     FOREIGN DATA WRAPPER duckdb_wrapper
                     OPTIONS (
                       type 's3',
                       key_id 'admin',
                       secret 'password',
                       region 'us-east-1',
                       endpoint 'localhost:8000',
                       url_style 'path',
                       use_ssl 'false'
                     )"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE SERVER duckdb_server_iceberg
                     FOREIGN DATA WRAPPER duckdb_wrapper
                     OPTIONS (
                       type 'iceberg',
                       key_id 'admin',
                       secret 'password',
                       region 'us-east-1',
                       endpoint 'localhost:8000',
                       url_style 'path',
                       use_ssl 'false',
                       token 'test',
                       warehouse 'warehouse',
                       catalog_uri 'localhost:8181'
                     )"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE SERVER duckdb_server_motherduck
                    FOREIGN DATA WRAPPER duckdb_wrapper
                    OPTIONS (
                        type 'md',
                        database 'my_db',
                        motherduck_token 'my_token'
                    )"#,
                None,
                &[],
            )
            .unwrap();
            c.update(r#"CREATE SCHEMA IF NOT EXISTS duckdb"#, None, &[])
                .unwrap();
            c.update(
                r#"IMPORT FOREIGN SCHEMA s3 FROM SERVER duckdb_server_s3 INTO duckdb
                    OPTIONS (
                        tables '
                            s3://warehouse/test_data.csv,
                            s3://warehouse/test_data.parquet
                        ',
                        strict 'true'
                    )"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"IMPORT FOREIGN SCHEMA "docs_example" FROM SERVER duckdb_server_iceberg INTO duckdb"#,
                None,
                &[],
            )
            .unwrap();
            let results = c
                .select(
                    "SELECT * FROM duckdb.s3_0_test_data order by name",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("name").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec!["Alex", "Bert", "Carl"]);

            let results = c
                .select(
                    "SELECT * FROM duckdb.s3_1_test_data order by id limit 3",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| {
                    r.get_by_name::<pgrx::datum::Timestamp, _>("timestamp_col")
                        .unwrap()
                })
                .collect::<Vec<_>>();
            assert_eq!(
                results,
                vec![
                    pgrx::datum::Timestamp::from_str("2009-01-01 00:00:00").unwrap(),
                    pgrx::datum::Timestamp::from_str("2009-01-01 00:01:00").unwrap(),
                    pgrx::datum::Timestamp::from_str("2009-02-01 00:00:00").unwrap(),
                ]
            );

            let results = c
                .select(
                    "SELECT datetime,symbol,bid,ask,details,amt,dt,tstz,bin,bcol,list,icol,map,lcol
                     FROM duckdb.iceberg_docs_example_bids
                     WHERE symbol in ('APL', 'MCS')
                     order by symbol",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("symbol").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec!["APL", "MCS"]);

            let results = c
                .select(
                    "SELECT *
                     FROM duckdb.iceberg_docs_example_bids
                     WHERE symbol = 'APL'",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<pgrx::datum::JsonB, _>("details").unwrap())
                .map(|v| v.0.clone())
                .collect::<Vec<_>>();
            assert_eq!(
                results,
                vec![json!({
                    "created_by": "alice",
                    "balance": 222.33,
                    "count": 42,
                    "valid": true
                })]
            );
        });
    }

    #[pg_test]
    fn duckdb_timestamp_precision() {
        use pgrx::datum::{Timestamp, TimestampWithTimeZone};

        Spi::connect_mut(|c| {
            c.update(
                r#"CREATE FOREIGN DATA WRAPPER duckdb_timestamp_wrapper
                     HANDLER duckdb_fdw_handler VALIDATOR duckdb_fdw_validator"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE SERVER duckdb_timestamp_server
                     FOREIGN DATA WRAPPER duckdb_timestamp_wrapper
                     OPTIONS (
                       type 's3',
                       key_id 'admin',
                       secret 'password',
                       region 'us-east-1',
                       endpoint 'localhost:8000',
                       url_style 'path',
                       use_ssl 'false'
                     )"#,
                None,
                &[],
            )
            .unwrap();
            // Use a source subquery with typed values so no storage service is needed.
            c.update(
                r#"CREATE FOREIGN TABLE duckdb_timestamp_data (
                       id integer, ts timestamp, tstz timestamptz
                     )
                     SERVER duckdb_timestamp_server
                     OPTIONS (table $duckdb$(
                       SELECT * FROM (VALUES
                         (1, TIMESTAMP '1969-12-31 23:59:59.750000', TIMESTAMPTZ '1969-12-31 23:59:59.750000+00'),
                         (2, TIMESTAMP '1970-01-01 00:00:00.000001', TIMESTAMPTZ '1970-01-01 00:00:00.000001+00'),
                         (3, TIMESTAMP '2000-01-01 00:00:00.999999', TIMESTAMPTZ '2000-01-01 00:00:00.999999+00'),
                         (4, TIMESTAMP '2026-01-05 12:34:56.123456', TIMESTAMPTZ '2026-01-05 12:34:56.123456+05:30'),
                         (5, TIMESTAMP '1970-01-01 00:00:00', TIMESTAMPTZ '1970-01-01 00:00:00+00'),
                         (6, TIMESTAMP '2000-01-01 00:00:00', TIMESTAMPTZ '2000-01-01 00:00:00+00'),
                         (7, TIMESTAMP '2026-01-05 12:34:56', TIMESTAMPTZ '2026-01-05 12:34:56+05:30'),
                         (8, TIMESTAMP '2026-01-05 12:34:56.654321', TIMESTAMPTZ '2026-01-05 12:34:56.654321+05:30'),
                         (9, NULL::TIMESTAMP, NULL::TIMESTAMPTZ)
                       ) AS t(id, ts, tstz)
                     )$duckdb$)"#,
                None,
                &[],
            )
            .unwrap();

            let expected = [
                (
                    Some("1969-12-31 23:59:59.750000"),
                    Some("1969-12-31 23:59:59.750000+00"),
                ),
                (
                    Some("1970-01-01 00:00:00.000001"),
                    Some("1970-01-01 00:00:00.000001+00"),
                ),
                (
                    Some("2000-01-01 00:00:00.999999"),
                    Some("2000-01-01 00:00:00.999999+00"),
                ),
                (
                    Some("2026-01-05 12:34:56.123456"),
                    Some("2026-01-05 07:04:56.123456+00"),
                ),
                (Some("1970-01-01 00:00:00"), Some("1970-01-01 00:00:00+00")),
                (Some("2000-01-01 00:00:00"), Some("2000-01-01 00:00:00+00")),
                (Some("2026-01-05 12:34:56"), Some("2026-01-05 07:04:56+00")),
                (
                    Some("2026-01-05 12:34:56.654321"),
                    Some("2026-01-05 07:04:56.654321+00"),
                ),
                (None, None),
            ]
            .into_iter()
            .enumerate()
            .map(|(i, (ts, tstz))| {
                (
                    (i + 1) as i32,
                    ts.map(|s| Timestamp::from_str(s).unwrap()),
                    tstz.map(|s| TimestampWithTimeZone::from_str(s).unwrap()),
                )
            })
            .collect::<Vec<_>>();

            let actual = [
                "SET LOCAL TIME ZONE 'UTC'",
                "SET LOCAL TIME ZONE 'America/Los_Angeles'",
            ]
            .map(|sql| {
                c.update(sql, None, &[]).unwrap();
                let mut rows = c
                    .select("SELECT id, ts, tstz FROM duckdb_timestamp_data", None, &[])
                    .unwrap()
                    .map(|r| {
                        (
                            r.get_by_name::<i32, _>("id").unwrap().unwrap(),
                            r.get_by_name::<Timestamp, _>("ts").unwrap(),
                            r.get_by_name::<TimestampWithTimeZone, _>("tstz").unwrap(),
                        )
                    })
                    .collect::<Vec<_>>();
                rows.sort_by_key(|(id, _, _)| *id);
                rows
            });
            assert_eq!(actual, [expected.clone(), expected]);
        });
    }

    #[pg_test]
    fn duckdb_timestamp_precision_driver_units() {
        use crate::fdw::duckdb_fdw::mapper::{RawCell, read_cell, to_cell};
        use pgrx::{
            datum::{Timestamp, TimestampWithTimeZone},
            pg_sys,
        };
        use supabase_wrappers::prelude::Cell;

        let conn = duckdb::Connection::open_in_memory().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT TIMESTAMP '1970-01-01 00:00:00.000001' AS ts,
                        TIMESTAMPTZ '1969-12-31 23:59:59.750000+00' AS tstz",
            )
            .unwrap();
        let mut rows = stmt.query([]).unwrap();
        let row = rows.next().unwrap().unwrap();

        let ts = read_cell(row, 0, pg_sys::TIMESTAMPOID, "ts").unwrap();
        let tstz = read_cell(row, 1, pg_sys::TIMESTAMPTZOID, "tstz").unwrap();

        assert!(matches!(&ts, Some(RawCell::Timestamp(1))));
        assert!(matches!(&tstz, Some(RawCell::Timestamptz(-250_000))));

        let Some(Cell::Timestamp(ts)) = to_cell(ts).unwrap() else {
            panic!("expected a timestamp");
        };
        let Some(Cell::Timestamptz(tstz)) = to_cell(tstz).unwrap() else {
            panic!("expected a timestamptz");
        };
        assert_eq!(
            (ts, tstz),
            (
                Timestamp::from_str("1970-01-01 00:00:00.000001").unwrap(),
                TimestampWithTimeZone::from_str("1969-12-31 23:59:59.750000+00").unwrap(),
            ),
        );
    }

    #[pg_test]
    #[should_panic]
    fn duckdb_local_file_read() {
        Spi::connect_mut(|c| {
            c.update(
                r#"CREATE FOREIGN DATA WRAPPER duckdb_wrapper
                     HANDLER duckdb_fdw_handler VALIDATOR duckdb_fdw_validator"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE SERVER duckdb_server_s3
                     FOREIGN DATA WRAPPER duckdb_wrapper
                     OPTIONS (
                       type 's3',
                       key_id 'admin',
                       secret 'password',
                       region 'us-east-1',
                       endpoint 'localhost:8000',
                       url_style 'path',
                       use_ssl 'false'
                     )"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE FOREIGN TABLE duckdb.passwd (a text)
                   SERVER duckdb_server_s3
                   OPTIONS (
                     table 'read_csv(''/etc/passwd'', sep = '':'')'
                   )"#,
                None,
                &[],
            )
            .unwrap();
            let _results = c.select("SELECT * FROM duckdb.passwd", None, &[]);
        });
    }

    #[pg_test]
    fn duckdb_sanitize_input() {
        use crate::fdw::duckdb_fdw::duckdb_fdw::DuckDBCellFormatter;
        use supabase_wrappers::prelude::{Cell, CellFormatter};

        let mut fmt = DuckDBCellFormatter;

        // quote is escaped by doubling it
        assert_eq!(fmt.fmt_cell(&Cell::String("a'b".into())), "'a''b'");

        // backslash is not an escape character, so it is kept as is
        assert_eq!(fmt.fmt_cell(&Cell::String(r"abc\".into())), r"'abc\'");
        assert_eq!(fmt.fmt_cell(&Cell::String(r"a\'b".into())), r"'a\''b'");

        // every array element is quoted and escaped, NULL stays NULL
        assert_eq!(
            fmt.fmt_cell(&Cell::StringArray(vec![
                Some("a".into()),
                None,
                Some("b'c".into())
            ])),
            "['a',null,'b''c']"
        );
    }

    /// Start an unresponsive server and create a foreign table.
    #[cfg(test)]
    fn setup_unresponsive_server() -> UnresponsiveServer {
        let server = UnresponsiveServer::start();
        let port = server.port;

        server.execute(
            r#"CREATE FOREIGN DATA WRAPPER duckdb_wrapper
                         HANDLER duckdb_fdw_handler VALIDATOR duckdb_fdw_validator"#,
        );

        server.execute(&format!(
            r#"CREATE SERVER duckdb_server
                         FOREIGN DATA WRAPPER duckdb_wrapper
                         OPTIONS (
                            type 's3',
                            key_id 'admin',
                            secret 'password',
                            region 'us-east-1',
                            endpoint '127.0.0.1:{port}',
                            url_style 'path',
                            use_ssl 'false'
                         )"#
        ));

        server.execute(
            r#"
                  CREATE FOREIGN TABLE duckdb_table (id bigint)
                  SERVER duckdb_server
                  OPTIONS (
                    table '''s3://warehouse/test_data.csv'''
                  )
             "#,
        );

        server
    }

    #[test]
    fn duckdb_backend_cancellable() {
        let server = setup_unresponsive_server();
        server.assert_cancellable("SELECT * from duckdb_table");
    }

    #[test]
    fn duckdb_backend_terminable() {
        let server = setup_unresponsive_server();
        server.assert_terminable("SELECT * from duckdb_table");
    }

    #[test]
    fn duckdb_backend_statement_timeout() {
        let server = setup_unresponsive_server();
        server.assert_statement_timeout("SELECT * from duckdb_table");
    }
}
