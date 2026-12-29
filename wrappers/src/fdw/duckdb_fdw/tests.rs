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
    fn duckdb_limit_pushdown() {
        Spi::connect_mut(|c| {
            c.update(
                r#"CREATE FOREIGN DATA WRAPPER duckdb_wrapper
                     HANDLER duckdb_fdw_handler VALIDATOR duckdb_fdw_validator"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE SERVER duckdb_server_limit
                     FOREIGN DATA WRAPPER duckdb_wrapper
                     OPTIONS (
                       type 's3',
                       key_id 'admin',
                       secret 'password',
                       region 'us-east-1'
                     )"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE FOREIGN TABLE limit_test (id bigint, name text)
                   SERVER duckdb_server_limit
                   OPTIONS (
                     table '(select i::bigint as id, ''name'' || i as name from range(100) r(i))'
                   )"#,
                None,
                &[],
            )
            .unwrap();
            c.update("CREATE TABLE limit_local (id bigint)", None, &[])
                .unwrap();
            c.update("INSERT INTO limit_local VALUES (90)", None, &[])
                .unwrap();

            let ids = |sql: &str| -> Vec<i64> {
                c.select(sql, None, &[])
                    .unwrap()
                    .filter_map(|r| r.get::<i64>(1).unwrap())
                    .collect()
            };

            // the limit is still pushed down when the scan returns the final rows
            assert_eq!(
                ids("SELECT id FROM limit_test WHERE id >= 10 ORDER BY id DESC LIMIT 3"),
                vec![99, 98, 97]
            );

            // a filter evaluated locally must see every row
            assert_eq!(
                ids("SELECT id FROM limit_test WHERE lower(name) = 'name50' LIMIT 1"),
                vec![50]
            );

            // a join consumes the scan's rows
            assert_eq!(
                ids("SELECT id FROM limit_test JOIN limit_local USING (id) LIMIT 1"),
                vec![90]
            );

            // a window function needs the whole input
            assert_eq!(
                ids("SELECT count(*) OVER () FROM limit_test LIMIT 1"),
                vec![100]
            );

            // DISTINCT removes rows after the scan
            assert_eq!(
                ids("SELECT DISTINCT id / 50 FROM limit_test ORDER BY 1 LIMIT 2"),
                vec![0, 1]
            );

            // an ORDER BY expression is sorted locally
            assert_eq!(
                ids("SELECT id FROM limit_test ORDER BY -id LIMIT 1"),
                vec![99]
            );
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
