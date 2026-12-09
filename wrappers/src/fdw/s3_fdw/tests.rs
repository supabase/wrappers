#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod tests {
    use crate::test_utils::assert_cols;
    #[cfg(test)]
    use crate::unresponsive_server::UnresponsiveServer;
    use pgrx::prelude::*;

    #[pg_test]
    fn s3_smoketest() {
        Spi::connect_mut(|c| {
            // pin session time zone for text assertions
            c.update("SET TIME ZONE 'UTC'", None, &[]).unwrap();
            c.update(
                r#"CREATE FOREIGN DATA WRAPPER s3_wrapper
                     HANDLER s3_fdw_handler VALIDATOR s3_fdw_validator"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE SERVER s3_server
                     FOREIGN DATA WRAPPER s3_wrapper
                     OPTIONS (
                       aws_access_key_id 'admin',
                       aws_secret_access_key 'password',
                       aws_region 'us-east-1',
                       endpoint_url 'http://localhost:8000',
                       path_style_url 'true'
                     )"#,
                None,
                &[],
            )
            .unwrap();

            c.update(
                r#"
                CREATE FOREIGN TABLE s3_test_table_csv (
                  name text,
                  sex text,
                  age text,
                  height text,
                  weight text
                )
                SERVER s3_server
                OPTIONS (
                    uri 's3://warehouse/test_data.csv',
                    format 'csv',
                    has_header 'true',
                    delimiter ','
                  )
             "#,
                None,
                &[],
            )
            .unwrap();

            c.update(
                r#"
                CREATE FOREIGN TABLE s3_test_table_csv_gz (
                  name text,
                  sex text,
                  age text,
                  height text,
                  weight text
                )
                SERVER s3_server
                OPTIONS (
                    uri 's3://warehouse/test_data.csv.gz',
                    format 'csv',
                    has_header 'true',
                    compress 'gzip'
                  )
             "#,
                None,
                &[],
            )
            .unwrap();

            c.update(
                r#"
                CREATE FOREIGN TABLE s3_test_table_jsonl (
                  name text,
                  sex text,
                  age text,
                  height text,
                  weight text
                )
                SERVER s3_server
                OPTIONS (
                    uri 's3://warehouse/test_data.jsonl',
                    format 'jsonl'
                  )
             "#,
                None,
                &[],
            )
            .unwrap();

            c.update(
                r#"
                CREATE FOREIGN TABLE s3_test_table_jsonl_bz (
                  name text,
                  sex text,
                  age text,
                  height text,
                  weight text
                )
                SERVER s3_server
                OPTIONS (
                    uri 's3://warehouse/test_data.jsonl.bz2',
                    format 'jsonl',
                    compress 'bzip2'
                  )
             "#,
                None,
                &[],
            )
            .unwrap();

            c.update(
                r#"
                CREATE FOREIGN TABLE s3_test_table_parquet (
                  id integer,
                  bool_col boolean,
                  tinyint_col integer,
                  smallint_col integer,
                  int_col integer,
                  bigint_col bigint,
                  float_col real,
                  double_col double precision,
                  date_string_col text,
                  string_col text,
                  timestamp_col timestamp
                )
                SERVER s3_server
                OPTIONS (
                    uri 's3://warehouse/test_data.parquet',
                    format 'parquet'
                  )
             "#,
                None,
                &[],
            )
            .unwrap();

            c.update(
                r#"
                CREATE FOREIGN TABLE s3_test_table_parquet_gz (
                  id integer,
                  bool_col boolean,
                  tinyint_col integer,
                  smallint_col integer,
                  int_col integer,
                  bigint_col bigint,
                  float_col real,
                  double_col double precision,
                  date_string_col text,
                  string_col text,
                  timestamp_col timestamp
                )
                SERVER s3_server
                OPTIONS (
                    uri 's3://warehouse/test_data.parquet.gz',
                    format 'parquet',
                    compress 'gzip'
                  )
             "#,
                None,
                &[],
            )
            .unwrap();

            c.update(
                r#"
                CREATE FOREIGN TABLE s3_test_table_parquet_titanic (
                    "PassengerId" bigint,
                    "Survived" bigint,
                    "Pclass" bigint,
                    "Name" text,
                    "Sex" text,
                    "Age" double precision,
                    "SibSp" bigint,
                    "Parch" bigint,
                    "Ticket" text,
                    "Fare" double precision,
                    "Cabin" text,
                    "Embarked" text
                )
                SERVER s3_server
                OPTIONS (
                    uri 's3://warehouse/test_data_titanic.parquet',
                    format 'parquet'
                  )
             "#,
                None,
                &[],
            )
            .unwrap();

            c.update(
                r#"
                CREATE FOREIGN TABLE s3_test_table_tsv (
                  name text,
                  sex text,
                  age text,
                  height text,
                  weight text
                )
                SERVER s3_server
                OPTIONS (
                    uri 's3://warehouse/test_data.tsv',
                    format 'csv',
                    has_header 'true',
                    delimiter E'\t'
                  )
             "#,
                None,
                &[],
            )
            .unwrap();

            let check_test_table = |table| {
                let sql = format!("SELECT * FROM {table} ORDER BY name LIMIT 1");
                let results = c
                    .select(&sql, None, &[])
                    .unwrap()
                    .filter_map(|r| {
                        r.get_by_name::<&str, _>("name")
                            .unwrap()
                            .zip(r.get_by_name::<&str, _>("age").unwrap())
                            .zip(r.get_by_name::<&str, _>("height").unwrap())
                    })
                    .collect::<Vec<_>>();
                assert_eq!(results, vec![(("Alex", "41"), "74")]);
            };

            check_test_table("s3_test_table_csv");
            check_test_table("s3_test_table_csv_gz");
            check_test_table("s3_test_table_jsonl");
            check_test_table("s3_test_table_jsonl_bz");
            check_test_table("s3_test_table_tsv");

            let check_parquet_table = |table| {
                let sql = format!("SELECT * FROM {table} ORDER BY id LIMIT 1");
                let results = c
                    .select(&sql, None, &[])
                    .unwrap()
                    .filter_map(|r| {
                        r.get_by_name::<i32, _>("id")
                            .unwrap()
                            .zip(r.get_by_name::<&str, _>("date_string_col").unwrap())
                    })
                    .collect::<Vec<_>>();
                assert_eq!(results, vec![(0, "01/01/09")]);
            };

            check_parquet_table("s3_test_table_parquet");
            check_parquet_table("s3_test_table_parquet_gz");
            for table in ["s3_test_table_parquet", "s3_test_table_parquet_gz"] {
                assert_cols(
                    c,
                    &format!("{table} WHERE id = 1"),
                    &[
                        ("id", Some("1")),
                        ("bool_col", Some("false")),
                        ("tinyint_col", Some("1")),
                        ("smallint_col", Some("1")),
                        ("int_col", Some("1")),
                        ("bigint_col", Some("10")),
                        ("float_col", Some("1.1")),
                        ("double_col", Some("10.1")),
                        ("date_string_col", Some("01/01/09")),
                        ("string_col", Some("1")),
                        ("timestamp_col", Some("2009-01-01 00:01:00")),
                    ],
                );
            }

            let sql = "SELECT * FROM s3_test_table_parquet_titanic ORDER BY 1 LIMIT 1";
            let results = c
                .select(sql, None, &[])
                .unwrap()
                .filter_map(|r| {
                    r.get_by_name::<i64, _>("PassengerId")
                        .unwrap()
                        .zip(r.get_by_name::<&str, _>("Name").unwrap())
                })
                .collect::<Vec<_>>();
            assert_eq!(results, vec![(1, "Braund, Mr. Owen Harris")]);
            assert_cols(
                c,
                r#"s3_test_table_parquet_titanic WHERE "PassengerId" = 1"#,
                &[
                    (r#""PassengerId""#, Some("1")),
                    (r#""Survived""#, Some("0")),
                    (r#""Pclass""#, Some("3")),
                    (r#""Name""#, Some("Braund, Mr. Owen Harris")),
                    (r#""Sex""#, Some("male")),
                    (r#""Age""#, Some("22")),
                    (r#""SibSp""#, Some("1")),
                    (r#""Parch""#, Some("0")),
                    (r#""Ticket""#, Some("A/5 21171")),
                    (r#""Fare""#, Some("7.25")),
                    (r#""Cabin""#, None),
                    (r#""Embarked""#, Some("S")),
                ],
            );
            assert_cols(
                c,
                r#"s3_test_table_parquet_titanic WHERE "PassengerId" = 6"#,
                &[(r#""Age""#, None)],
            );
        });
    }

    /// Start an unresponsive server and create a foreign table.
    #[cfg(test)]
    fn setup_unresponsive_server() -> UnresponsiveServer {
        setup_server(UnresponsiveServer::start())
    }

    /// Start a server which answers the initial `GetObject` with headers
    /// only and stalls every following request (Parquet footer/range reads),
    /// so cancellation is exercised inside the Parquet reader futures.
    #[cfg(test)]
    fn setup_staged_parquet_server() -> UnresponsiveServer {
        setup_server(UnresponsiveServer::start_staged(
            b"HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\nContent-Type: application/octet-stream\r\n\r\n",
        ))
    }

    #[cfg(test)]
    fn setup_server(server: UnresponsiveServer) -> UnresponsiveServer {
        let port = server.port;

        server.execute(
            r#"CREATE FOREIGN DATA WRAPPER s3_wrapper
                         HANDLER s3_fdw_handler VALIDATOR s3_fdw_validator"#,
        );

        server.execute(&format!(
            r#"CREATE SERVER s3_server
                         FOREIGN DATA WRAPPER s3_wrapper
                         OPTIONS (
                           aws_access_key_id 'admin',
                           aws_secret_access_key 'password',
                           aws_region 'us-east-1',
                           endpoint_url 'http://127.0.0.1:{port}',
                           path_style_url 'true'
                         )"#
        ));

        server.execute(
            r#"
                  CREATE FOREIGN TABLE s3_table (name text)
                  SERVER s3_server
                  OPTIONS (
                    uri 's3://warehouse/test_data.csv',
                    format 'csv',
                    has_header 'true',
                    delimiter ','
                  )
             "#,
        );

        server.execute(
            r#"
                  CREATE FOREIGN TABLE s3_parquet_table (name text)
                  SERVER s3_server
                  OPTIONS (
                    uri 's3://warehouse/test_data.parquet',
                    format 'parquet'
                  )
             "#,
        );

        server
    }

    #[test]
    fn s3_backend_cancellable() {
        let server = setup_unresponsive_server();
        server.assert_cancellable("SELECT * from s3_table");
    }

    #[test]
    fn s3_backend_terminable() {
        let server = setup_unresponsive_server();
        server.assert_terminable("SELECT * from s3_table");
    }

    #[test]
    fn s3_backend_statement_timeout() {
        let server = setup_unresponsive_server();
        server.assert_statement_timeout("SELECT * from s3_table");
    }

    #[test]
    fn s3_parquet_backend_cancellable() {
        let server = setup_staged_parquet_server();
        server.assert_cancellable("SELECT * from s3_parquet_table");
    }

    #[test]
    fn s3_parquet_backend_terminable() {
        let server = setup_staged_parquet_server();
        server.assert_terminable("SELECT * from s3_parquet_table");
    }

    #[test]
    fn s3_parquet_backend_statement_timeout() {
        let server = setup_staged_parquet_server();
        server.assert_statement_timeout("SELECT * from s3_parquet_table");
    }
}
