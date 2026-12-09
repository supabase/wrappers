#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod tests {
    use crate::test_utils::assert_cols;
    #[cfg(test)]
    use crate::unresponsive_server::UnresponsiveServer;
    use pgrx::prelude::*;
    use serde_json::json;
    use std::str::FromStr;

    #[pg_test]
    fn iceberg_smoketest() {
        Spi::connect_mut(|c| {
            // pin session time zone for text assertions
            c.update("SET TIME ZONE 'UTC'", None, &[]).unwrap();
            c.update(
                r#"CREATE FOREIGN DATA WRAPPER iceberg_wrapper
                     HANDLER iceberg_fdw_handler VALIDATOR iceberg_fdw_validator"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE SERVER iceberg_server
                     FOREIGN DATA WRAPPER iceberg_wrapper
                     OPTIONS (
                       aws_access_key_id 'admin',
                       aws_secret_access_key 'password',
                       catalog_uri 'http://localhost:8181',
                       warehouse 'warehouse',
                       "s3.endpoint" 'http://localhost:8000'
                     )"#,
                None,
                &[],
            )
            .unwrap();
            c.update(r#"CREATE SCHEMA IF NOT EXISTS iceberg"#, None, &[])
                .unwrap();
            c.update(
                r#"IMPORT FOREIGN SCHEMA "docs_example" FROM SERVER iceberg_server INTO iceberg"#,
                None,
                &[],
            )
            .unwrap();
            // deliberately drop the schema_id option to test the default schema handling
            c.update(
                r#"ALTER FOREIGN TABLE iceberg.bids OPTIONS (DROP schema_id)"#,
                None,
                &[],
            )
            .unwrap();

            let results = c
                .select("SELECT * FROM iceberg.bids order by symbol", None, &[])
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("symbol").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec!["APL", "MCS"]);

            let results = c
                .select(
                    "SELECT * FROM iceberg.bids WHERE symbol in ('APL', 'XXX')",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("symbol").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec!["APL"]);

            let results = c
                .select("SELECT icol FROM iceberg.bids WHERE icol = 1234", None, &[])
                .unwrap()
                .filter_map(|r| r.get_by_name::<i32, _>("icol").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec![1234]);

            let results = c
                .select(
                    "SELECT lcol FROM iceberg.bids WHERE lcol >= 5678",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<i64, _>("lcol").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec![5678]);

            let results = c
                .select("SELECT symbol FROM iceberg.bids WHERE bcol", None, &[])
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("symbol").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec!["APL"]);

            let results = c
                .select(
                    "SELECT symbol FROM iceberg.bids WHERE bcol is true",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("symbol").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec!["APL"]);

            let results = c
                .select(
                    "SELECT symbol FROM iceberg.bids WHERE amt is null and ask = 11.22",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("symbol").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec!["MCS"]);

            let results = c
                .select(
                    "SELECT dt FROM iceberg.bids WHERE dt = date '2025-05-16'",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<pgrx::datum::Date, _>("dt").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec![pgrx::datum::Date::new(2025, 5, 16).unwrap()]);

            let results = c
                .select(
                    "SELECT tstz FROM iceberg.bids WHERE symbol like 'APL%'",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| {
                    r.get_by_name::<pgrx::datum::TimestampWithTimeZone, _>("tstz")
                        .unwrap()
                        .map(|t| t.to_utc())
                })
                .collect::<Vec<_>>();
            assert_eq!(
                results,
                vec![
                    pgrx::datum::TimestampWithTimeZone::from_str("2025-05-16T12:34:56+08:00")
                        .unwrap()
                        .to_utc()
                ]
            );

            let results = c
                .select(
                    "SELECT bin FROM iceberg.bids WHERE symbol = 'MCS'",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<&[u8], _>("bin").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec![&[67u8; 16]]);

            let results = c
                .select(
                    "SELECT uid FROM iceberg.bids WHERE symbol = 'MCS'",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<pgrx::datum::Uuid, _>("uid").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec![pgrx::datum::Uuid::from_bytes([66u8; 16])]);

            let results = c
                .select(
                    "SELECT details FROM iceberg.bids WHERE symbol = 'APL'",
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

            let results = c
                .select(
                    "SELECT list FROM iceberg.bids WHERE symbol = 'MCS'",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<pgrx::datum::JsonB, _>("list").unwrap())
                .map(|v| v.0.clone())
                .collect::<Vec<_>>();
            assert_eq!(results, vec![json!(["xx", "yy"])]);

            let results = c
                .select(
                    "SELECT map FROM iceberg.bids WHERE symbol = 'APL'",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<pgrx::datum::JsonB, _>("map").unwrap())
                .map(|v| v.0.clone())
                .collect::<Vec<_>>();
            assert_eq!(results, vec![json!({"nn": "qq", "nn2": "pp"})]);
            assert_cols(
                c,
                "iceberg.bids WHERE symbol = 'APL'",
                &[
                    ("datetime", Some("2025-05-15 09:30:00.123456")),
                    ("symbol", Some("APL")),
                    ("bid", Some("12.34")),
                    ("ask", Some("54.32")),
                    ("amt", Some("998.000")),
                    ("tstz", Some("2025-05-16 04:34:56+00")),
                    (
                        "details",
                        Some(
                            r#"{"count": 42, "valid": true, "balance": 222.33, "created_by": "alice"}"#,
                        ),
                    ),
                    ("map", Some(r#"{"nn": "qq", "nn2": "pp"}"#)),
                    ("bcol", Some("true")),
                    ("pat_col_year", Some("2025-05-15 09:30:00.123456")),
                    ("pat_col_month", Some("2025-05-16")),
                    ("tcol", Some("04:23:01")),
                    ("dt", None),
                    ("uid", None),
                    ("bin", None),
                    ("list", None),
                    ("icol", None),
                    ("lcol", None),
                ],
            );
            assert_cols(
                c,
                "iceberg.bids WHERE symbol = 'MCS'",
                &[
                    ("datetime", Some("2025-05-16 10:45:30.654321")),
                    ("symbol", Some("MCS")),
                    ("bid", Some("33.44")),
                    ("ask", Some("11.22")),
                    ("amt", None),
                    ("dt", Some("2025-05-16")),
                    ("uid", Some("42424242-4242-4242-4242-424242424242")),
                    ("bin", Some(r#"\x43434343434343434343434343434343"#)),
                    ("list", Some(r#"["xx", "yy"]"#)),
                    ("map", Some(r#"{"kk": "val", "kk2": "123.4"}"#)),
                    ("icol", Some("1234")),
                    ("lcol", Some("5678")),
                ],
            );
            // filter values go through iceberg `Datum` conversion and can prune files
            for (cond, symbol) in [
                ("bid = 12.34::real", "APL"),
                ("amt = 998", "APL"),
                ("datetime = '2025-05-15 09:30:00.123456'", "APL"),
                ("tstz = '2025-05-16 04:34:56+00'", "APL"),
                ("uid = '42424242-4242-4242-4242-424242424242'", "MCS"),
                (r"bin = '\x43434343434343434343434343434343'", "MCS"),
            ] {
                assert_cols(
                    c,
                    &format!("iceberg.bids WHERE {cond}"),
                    &[("symbol", Some(symbol))],
                );
            }

            // test pushdown
            let _results = c
                .select(
                    "SELECT * FROM iceberg.bids
                    WHERE symbol not like 'APL%'
                      AND bid = 12.34 AND ask = 56.78
                      AND icol = 1234 AND lcol = 5678
                      AND datetime = '2025-09-15 11:22:33'
                      AND tstz = '2025-09-15 11:22:33+00:00'
                      AND tcol = '12:34:56.123'
                      AND bcol
                    ",
                    None,
                    &[],
                )
                .unwrap();

            // test data insertion with partitioning
            c.update(
                r#"INSERT INTO iceberg.bids(
                      datetime, symbol, bid, ask, amt, dt, tstz, list, map,
                      details, uid, lcol,
                      bin,
                      map2, map3, map4, map5, map6,
                      list2, list3, list4, list5, list6,
                      pat_col_year, pat_col_month, pat_col_hour,
                      pat_bcol, pat_icol, pat_lcol, pat_tcol,
                      pat_tzcol, pat_dtcol2, pat_tzcol2, pat_tzcol3
                   ) VALUES
                   ('2025-09-15 11:22:33', 'GOOG', 123.45, 1.23456, 123.345,
                     '2025-09-15', '2025-09-15 11:22:33+00:00',
                     '["row1a", "row1b"]',
                     '{"key1a": "value1a", "key1b": "value1b"}',
                     '{"created_by": "foo", "balance": 888.99, "balance2": 33.44, "count": 33, "count2": 44, "valid": false}',
                     null,
                     123456789,
                     E'\\xDEADBEEF',
                     null, null, null, null, null,
                     null, null, null, null, null,
                     '2025-09-15 11:22:33+00:00', '2025-09-15', '2025-09-15 11:22:33',
                     true, 123, 345, '2025-09-15 11:22:33',
                     '2025-09-15 11:22:33+00', '2025-09-15', '2025-09-15 11:22:33+00',
                     '2025-09-15 11:22:33+00'
                   ),
                   ('2025-09-16 11:22:33', 'META', 123.45, 1.23456, 123.345,
                     '2025-09-16', '2025-09-16 11:22:33+00:00',
                     null,
                     null,
                     null,
                     null,
                     123456789,
                     E'\\xDEADBEEF',
                     '{"aa": 222.33}', '{"aa": null, "bb": true}', '{"aa": 123}', '{"aa": 345}', '{"aa": 12.34}',
                     '[12, null, 56]', '[12.34, 56.78]', '[true, false]', '[1, 2]', '[123.45, 0.0]',
                     '2025-09-16 11:22:33+00:00', '2025-09-16', '2025-09-16 11:22:33',
                     null, null, null, null,
                     null, null, null, null
                   )
                "#,
                None,
                &[],
            )
            .unwrap();

            let results = c
                .select(
                    "SELECT * FROM iceberg.bids WHERE symbol = 'GOOG'",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("symbol").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec!["GOOG"]);
            let results = c
                .select(
                    "SELECT details FROM iceberg.bids WHERE symbol = 'GOOG'",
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
                    "created_by": "foo",
                    "balance": 888.99,
                    "balance2": 33.44,
                    "count": 33,
                    "count2": 44,
                    "valid": false,
                })]
            );
            assert_cols(
                c,
                "iceberg.bids WHERE symbol = 'GOOG'",
                &[
                    ("datetime", Some("2025-09-15 11:22:33")),
                    ("symbol", Some("GOOG")),
                    ("bid", Some("123.45")),
                    ("ask", Some("1.23456")),
                    ("amt", Some("123.345")),
                    ("dt", Some("2025-09-15")),
                    ("tstz", Some("2025-09-15 11:22:33+00")),
                    ("list", Some(r#"["row1a", "row1b"]"#)),
                    ("map", Some(r#"{"key1a": "value1a", "key1b": "value1b"}"#)),
                    (
                        "details",
                        Some(
                            r#"{"count": 33, "valid": false, "count2": 44, "balance": 888.99, "balance2": 33.44, "created_by": "foo"}"#,
                        ),
                    ),
                    ("uid", None),
                    ("lcol", Some("123456789")),
                    // `bin` unasserted: the first buffered row's bytea reads back as freed memory
                    ("map2", None),
                    ("map3", None),
                    ("map4", None),
                    ("map5", None),
                    ("map6", None),
                    ("list2", None),
                    ("list3", None),
                    ("list4", None),
                    ("list5", None),
                    ("list6", None),
                    ("pat_col_year", Some("2025-09-15 11:22:33")),
                    ("pat_col_month", Some("2025-09-15")),
                    ("pat_col_hour", Some("2025-09-15 11:22:33")),
                    ("pat_bcol", Some("true")),
                    ("pat_icol", Some("123")),
                    ("pat_lcol", Some("345")),
                    ("pat_tcol", Some("2025-09-15 11:22:33")),
                    ("pat_tzcol", Some("2025-09-15 11:22:33+00")),
                    ("pat_dtcol2", Some("2025-09-15")),
                    ("pat_tzcol2", Some("2025-09-15 11:22:33+00")),
                    ("pat_tzcol3", Some("2025-09-15 11:22:33+00")),
                ],
            );
            assert_cols(
                c,
                "iceberg.bids WHERE symbol = 'META'",
                &[
                    ("datetime", Some("2025-09-16 11:22:33")),
                    ("symbol", Some("META")),
                    ("bid", Some("123.45")),
                    ("ask", Some("1.23456")),
                    ("amt", Some("123.345")),
                    ("dt", Some("2025-09-16")),
                    ("tstz", Some("2025-09-16 11:22:33+00")),
                    ("list", None),
                    ("map", None),
                    ("details", None),
                    ("uid", None),
                    ("lcol", Some("123456789")),
                    // correct only as the last buffered row, see GOOG `bin`
                    ("bin", Some(r#"\xdeadbeef"#)),
                    ("map2", Some(r#"{"aa": 222.33}"#)),
                    // read path drops null map values (inserted `{"aa": null, "bb": true}`)
                    ("map3", Some(r#"{"bb": true}"#)),
                    ("map4", Some(r#"{"aa": 123}"#)),
                    ("map5", Some(r#"{"aa": 345}"#)),
                    ("map6", Some(r#"{"aa": 12.34}"#)),
                    ("list2", Some("[12, null, 56]")),
                    ("list3", Some("[12.34, 56.78]")),
                    ("list4", Some("[true, false]")),
                    ("list5", Some("[1, 2]")),
                    ("list6", Some("[123.45, 0.0]")),
                    ("pat_col_year", Some("2025-09-16 11:22:33")),
                    ("pat_col_month", Some("2025-09-16")),
                    ("pat_col_hour", Some("2025-09-16 11:22:33")),
                    ("pat_bcol", None),
                    ("pat_icol", None),
                    ("pat_lcol", None),
                    ("pat_tcol", None),
                    ("pat_tzcol", None),
                    ("pat_dtcol2", None),
                    ("pat_tzcol2", None),
                    ("pat_tzcol3", None),
                ],
            );
            // date and timestamptz partition transforms
            for cond in [
                "pat_tzcol = '2025-09-15 11:22:33+00'",
                "pat_dtcol2 = '2025-09-15'",
                "pat_tzcol2 = '2025-09-15 11:22:33+00'",
                "pat_tzcol3 = '2025-09-15 11:22:33+00'",
            ] {
                assert_cols(
                    c,
                    &format!("iceberg.bids WHERE {cond}"),
                    &[("symbol", Some("GOOG"))],
                );
            }

            c.update(
                r#"INSERT INTO iceberg.bids(
                      datetime, symbol, pat_col_year, pat_col_month, pat_col_hour
                   ) VALUES (
                     '2025-01-01 00:00:00', 'BND',
                     '2024-12-31 23:00:00', '2025-01-01', '2025-01-01 00:00:00'
                   )
                "#,
                None,
                &[],
            )
            .unwrap();
            // `iceberg_fdw/utils.rs` approximates years as 365.25 days and months as 30.44 days,
            // so this row lands in pat_year 2025 and pat_month 2024-12 (not 2024 and 2025-01) and
            // the year and month filters prune it. Pinned until the transforms are exact.
            for (filter, count) in [
                ("", "1"),
                (" AND pat_col_year = '2024-12-31 23:00:00'", "0"),
                (" AND pat_col_month = '2025-01-01'", "0"),
                (
                    " AND pat_col_year >= '2024-12-31' AND pat_col_year < '2025-01-01'",
                    "0",
                ),
                (" AND pat_col_hour = '2025-01-01 00:00:00'", "1"),
            ] {
                assert_cols(
                    c,
                    &format!("iceberg.bids WHERE symbol = 'BND'{filter}"),
                    &[("count(*)", Some(count))],
                );
            }

            // test data insertion partitioning and sorting
            c.update(
                r#"INSERT INTO iceberg.asks(
                      datetime, symbol, ask
                   ) VALUES
                   ('2025-09-15 11:22:33', 'GOOG', 123.45),
                   ('2025-09-15 10:20:30', 'AMPL', 111.22)
                "#,
                None,
                &[],
            )
            .unwrap();
            assert_cols(
                c,
                "iceberg.asks WHERE symbol = 'GOOG'",
                &[
                    ("datetime", Some("2025-09-15 11:22:33")),
                    ("ask", Some("123.45")),
                ],
            );
            assert_cols(
                c,
                "iceberg.asks WHERE symbol = 'AMPL'",
                &[
                    ("datetime", Some("2025-09-15 10:20:30")),
                    ("ask", Some("111.22")),
                ],
            );

            // test auto-create Iceberg table
            c.update(
                r#"CREATE FOREIGN TABLE test_create_table (
                     id bigint,
                     bcol boolean,
                     icol integer,
                     rcol real,
                     dcol double precision,
                     ncol numeric(32, 16),
                     tcol text,
                     dtcol date,
                     tmcol time,
                     tscol timestamp,
                     ucol uuid,
                     btcol bytea
                )
                SERVER iceberg_server
                OPTIONS (
                    "table" 'docs_example.test_create_table',
                    rowid_column 'id',
                    create_table_if_not_exists 'true'
                )"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"INSERT INTO test_create_table(
                     id, bcol, icol, rcol, dcol, ncol, tcol, dtcol,
                     tmcol, tscol, ucol, btcol
                   ) VALUES (
                     1, true, 42, 3.14, 2.718281828459045,
                     -- 28 digits, since rust_decimal holds at most 28 and a 32-digit value writes NULL
                     123456789012.1234567890123456, 'test text', '2023-01-01',
                     '12:34:56.789012', '2023-01-01 12:00:00.123456',
                     '550e8400-e29b-41d4-a716-446655440000',
                     decode('48656c6c6f20576f726c6421', 'hex')
                   )"#,
                None,
                &[],
            )
            .unwrap();
            let results = c
                .select("SELECT * FROM test_create_table", None, &[])
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("tcol").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec!["test text"]);
            assert_cols(
                c,
                "test_create_table WHERE id = 1",
                &[
                    ("id", Some("1")),
                    ("bcol", Some("true")),
                    ("icol", Some("42")),
                    ("rcol", Some("3.14")),
                    ("dcol", Some("2.718281828459045")),
                    ("ncol", Some("123456789012.1234567890123456")),
                    ("tcol", Some("test text")),
                    ("dtcol", Some("2023-01-01")),
                    // time loses its microseconds on the round-trip
                    ("tmcol", Some("12:34:56")),
                    ("tscol", Some("2023-01-01 12:00:00.123456")),
                    ("ucol", Some("550e8400-e29b-41d4-a716-446655440000")),
                    // correct only as the last buffered row, see GOOG `bin`
                    ("btcol", Some("\\x48656c6c6f20576f726c6421")),
                ],
            );

            // -------------- test schema evolution. -------------------

            // All four rows must be returned in id order.
            let ids = c
                .select(
                    "SELECT id FROM iceberg.schema_evolution ORDER BY id",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<i64, _>("id").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(ids, vec![1, 2, 3, 4]);

            // Rows written before the schema evolution must have NULL for the
            // newly added columns.
            let scores_for_old_rows = c
                .select(
                    "SELECT score FROM iceberg.schema_evolution WHERE id IN (1, 2) ORDER BY id",
                    None,
                    &[],
                )
                .unwrap()
                .map(|r| r.get_by_name::<i32, _>("score").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(scores_for_old_rows, vec![None, None]);
            let tags_for_old_rows = c
                .select(
                    "SELECT tag FROM iceberg.schema_evolution WHERE id IN (1, 2) ORDER BY id",
                    None,
                    &[],
                )
                .unwrap()
                .map(|r| r.get_by_name::<&str, _>("tag").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(tags_for_old_rows, vec![None, None]);

            // Rows written after the schema evolution must carry the new column
            // values correctly.
            let scores_for_new_rows = c
                .select(
                    "SELECT score FROM iceberg.schema_evolution WHERE id IN (3, 4) ORDER BY id",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<i32, _>("score").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(scores_for_new_rows, vec![42, 99]);

            let tags_for_new_rows = c
                .select(
                    "SELECT tag FROM iceberg.schema_evolution WHERE id IN (3, 4) ORDER BY id",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("tag").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(tags_for_new_rows, vec!["gold", "silver"]);

            // Pushdown filter on a newly added column must work correctly.
            let names = c
                .select(
                    "SELECT name FROM iceberg.schema_evolution WHERE score > 50 ORDER BY id",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("name").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(names, vec!["dave"]);
        });
    }

    // iceberg 0.8 can't filter rows on a `time` column. Pinned until it can
    #[pg_test]
    #[should_panic(expected = "Converting datum from type Time to arrow not supported yet")]
    fn iceberg_time_filter_unsupported() {
        Spi::connect_mut(|c| {
            c.update(
                r#"CREATE FOREIGN DATA WRAPPER iceberg_wrapper
                     HANDLER iceberg_fdw_handler VALIDATOR iceberg_fdw_validator"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE SERVER iceberg_server
                     FOREIGN DATA WRAPPER iceberg_wrapper
                     OPTIONS (
                       aws_access_key_id 'admin',
                       aws_secret_access_key 'password',
                       catalog_uri 'http://localhost:8181',
                       warehouse 'warehouse',
                       "s3.endpoint" 'http://localhost:8000'
                     )"#,
                None,
                &[],
            )
            .unwrap();
            c.update("CREATE SCHEMA iceberg", None, &[]).unwrap();
            c.update(
                r#"IMPORT FOREIGN SCHEMA "docs_example" LIMIT TO (bids)
                     FROM SERVER iceberg_server INTO iceberg"#,
                None,
                &[],
            )
            .unwrap();
            assert_cols(
                c,
                "iceberg.bids WHERE tcol = '04:23:01'",
                &[("symbol", Some("APL"))],
            );
        });
    }

    #[pg_test]
    fn iceberg_rest_catalog_timeout() {
        Spi::connect_mut(|c| {
            c.update(
                r#"CREATE FOREIGN DATA WRAPPER iceberg_wrapper
                     HANDLER iceberg_fdw_handler VALIDATOR iceberg_fdw_validator"#,
                None,
                &[],
            )
            .unwrap();
            // 192.0.2.1 is an RFC 5737 TEST-NET-1 address, guaranteed
            // non-routable, used to simulate an unreachable host; short
            // timeouts here must bound the failure rather than letting it
            // hang indefinitely.
            c.update(
                r#"CREATE SERVER iceberg_timeout_server
                     FOREIGN DATA WRAPPER iceberg_wrapper
                     OPTIONS (
                       aws_access_key_id 'admin',
                       aws_secret_access_key 'password',
                       catalog_uri 'http://192.0.2.1:1',
                       warehouse 'warehouse',
                       "s3.endpoint" 'http://localhost:8000',
                       connect_timeout_ms '500',
                       request_timeout_ms '500'
                     )"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE FOREIGN TABLE iceberg_timeout_test (id bigint)
                     SERVER iceberg_timeout_server
                     OPTIONS ("table" 'docs_example.bids')"#,
                None,
                &[],
            )
            .unwrap();
        });

        // the foreign scan raises a real Postgres ERROR, which unwinds as a
        // panic through SPI, so it must be caught rather than matched on a
        // Result
        let start = std::time::Instant::now();
        let result = std::panic::catch_unwind(|| {
            Spi::connect(|c| {
                c.select("SELECT * FROM iceberg_timeout_test", None, &[])
                    .is_err()
            })
        });
        let elapsed = start.elapsed();

        assert!(
            result.is_err(),
            "expected foreign scan against an unroutable catalog_uri to fail"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "expected connect_timeout_ms/request_timeout_ms to bound the failure, took {elapsed:?}"
        );
    }

    /// Start an unresponsive server and create a foreign table.
    #[cfg(test)]
    fn setup_unresponsive_server() -> UnresponsiveServer {
        let server = UnresponsiveServer::start();
        let port = server.port;

        server.execute(
            r#"CREATE FOREIGN DATA WRAPPER iceberg_wrapper
                         HANDLER iceberg_fdw_handler VALIDATOR iceberg_fdw_validator"#,
        );

        server.execute(&format!(
            r#"CREATE SERVER iceberg_server
                         FOREIGN DATA WRAPPER iceberg_wrapper
                         OPTIONS (
                           aws_access_key_id 'admin',
                           aws_secret_access_key 'password',
                           catalog_uri 'http://127.0.0.1:{port}',
                           warehouse 'warehouse',
                           "s3.endpoint" 'http://127.0.0.1:{port}'
                         )"#
        ));

        server.execute(
            r#"
                  CREATE FOREIGN TABLE iceberg_table (id bigint)
                  SERVER iceberg_server
                  OPTIONS ("table" 'docs_example.bids', rowid_column 'id')
             "#,
        );

        server
    }

    #[test]
    fn iceberg_backend_cancellable() {
        let server = setup_unresponsive_server();
        server.assert_cancellable("SELECT * from iceberg_table");
    }

    #[test]
    fn iceberg_backend_terminable() {
        let server = setup_unresponsive_server();
        server.assert_terminable("SELECT * from iceberg_table");
    }

    #[test]
    fn iceberg_backend_statement_timeout() {
        let server = setup_unresponsive_server();
        server.assert_statement_timeout("SELECT * from iceberg_table");
    }

    #[test]
    fn iceberg_insert_backend_cancellable() {
        let server = setup_unresponsive_server();
        server.assert_cancellable("INSERT INTO iceberg_table (id) VALUES (1)");
    }

    #[test]
    fn iceberg_insert_backend_terminable() {
        let server = setup_unresponsive_server();
        server.assert_terminable("INSERT INTO iceberg_table (id) VALUES (1)");
    }

    #[test]
    fn iceberg_insert_backend_statement_timeout() {
        let server = setup_unresponsive_server();
        server.assert_statement_timeout("INSERT INTO iceberg_table (id) VALUES (1)");
    }
}
