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
    fn duckdb_nested_row_values() {
        Spi::connect_mut(|c| {
            c.update(
                "CREATE FOREIGN DATA WRAPPER duckdb_nested_wrapper HANDLER duckdb_fdw_handler VALIDATOR duckdb_fdw_validator",
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE SERVER duckdb_nested_server FOREIGN DATA WRAPPER duckdb_nested_wrapper
                     OPTIONS (type 's3', key_id 'admin', secret 'password', region 'us-east-1',
                              endpoint 'localhost:8000', url_style 'path', use_ssl 'false')"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE FOREIGN TABLE duckdb_nested_data (
                       id integer, lst jsonb, fixed_arr jsonb, details jsonb, attrs jsonb, label jsonb
                     ) SERVER duckdb_nested_server OPTIONS (table $duckdb$(
                       SELECT * FROM (VALUES
                         (1, NULL::INTEGER[], NULL::INTEGER[2], NULL::STRUCT(a INTEGER, b VARCHAR), NULL::MAP(VARCHAR, INTEGER), NULL::ENUM('red', 'blue')),
                         (2, [1, NULL]::INTEGER[], [1, 2]::INTEGER[2], {'a': 1, 'b': 'one'}, MAP(['k'], [1]), 'red'::ENUM('red', 'blue')),
                         (3, []::INTEGER[], [3, 4]::INTEGER[2], {'a': 2, 'b': 'two'}, MAP([]::VARCHAR[], []::INTEGER[]), 'blue'::ENUM('red', 'blue')),
                         (4, [7, 8]::INTEGER[], [5, 6]::INTEGER[2], {'a': 3, 'b': 'three'}, MAP(['q'], [9]), 'red'::ENUM('red', 'blue'))
                       ) AS t(id, lst, fixed_arr, details, attrs, label)
                     )$duckdb$)"#,
                None,
                &[],
            )
            .unwrap();

            let expected = [
                [None, None, None, None, None],
                [
                    Some(json!([1, null])),
                    Some(json!([1, 2])),
                    Some(json!({"a": 1, "b": "one"})),
                    Some(json!({"k": 1})),
                    Some(json!("red")),
                ],
                [
                    Some(json!([])),
                    Some(json!([3, 4])),
                    Some(json!({"a": 2, "b": "two"})),
                    Some(json!({})),
                    Some(json!("blue")),
                ],
                [
                    Some(json!([7, 8])),
                    Some(json!([5, 6])),
                    Some(json!({"a": 3, "b": "three"})),
                    Some(json!({"q": 9})),
                    Some(json!("red")),
                ],
            ];
            let names = ["lst", "fixed_arr", "details", "attrs", "label"];
            let mut seen = 0;
            for row in c
                .select("SELECT * FROM duckdb_nested_data ORDER BY id", None, &[])
                .unwrap()
            {
                assert_eq!(
                    row.get_by_name::<i32, _>("id").unwrap(),
                    Some(seen as i32 + 1)
                );
                for (name, want) in names.iter().zip(expected[seen].iter()) {
                    let got = row
                        .get_by_name::<pgrx::datum::JsonB, _>(*name)
                        .unwrap()
                        .map(|value| value.0);
                    assert_eq!(
                        got.as_ref(),
                        want.as_ref(),
                        "row {}, column {name}",
                        seen + 1
                    );
                }
                seen += 1;
            }
            assert_eq!(seen, expected.len());
        });
    }

    #[test]
    fn duckdb_nested_row_values_across_batches() {
        use crate::fdw::duckdb_fdw::mapper::{RawCell, read_cell};
        use duckdb::{
            Connection,
            types::{ListType, ValueRef},
        };
        use pgrx::pg_sys;

        for large in [false, true] {
            let conn = Connection::open_in_memory().unwrap();
            conn.execute_batch(&format!("SET arrow_large_buffer_size = {large};"))
                .unwrap();
            let mut stmt = conn.prepare("SELECT i, [i, i + 1] AS lst, struct_pack(n := i, items := [i]) AS details FROM range(4101) t(i)").unwrap();
            let mut rows = stmt.query([]).unwrap();
            let mut resets = 0;
            let mut seen = 0;
            while let Some(row) = rows.next().unwrap() {
                let i = row.get::<_, i64>(0).unwrap();
                match row.get_ref(1).unwrap() {
                    ValueRef::List(ListType::Regular(_), index) if !large => {
                        resets += usize::from(index == 0)
                    }
                    ValueRef::List(ListType::Large(_), index) if large => {
                        resets += usize::from(index == 0)
                    }
                    other => panic!("unexpected list representation: {other:?}"),
                }
                for (column, want) in [(1, json!([i, i + 1])), (2, json!({"n": i, "items": [i]}))] {
                    match read_cell(row, column, pg_sys::JSONBOID, "nested").unwrap() {
                        Some(RawCell::Json(got)) => {
                            assert_eq!(got, want, "row {i}, column {column}")
                        }
                        _ => panic!("expected JSON at row {i}, column {column}"),
                    }
                }
                seen += 1;
            }
            assert_eq!(seen, 4101);
            assert!(resets > 1, "test must cross Arrow batch boundaries");
        }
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
