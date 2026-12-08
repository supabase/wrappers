#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod tests {
    #[cfg(test)]
    use crate::unresponsive_server::UnresponsiveServer;
    use pgrx::prelude::*;

    #[pg_test]
    fn s3vectors_smoketest() {
        Spi::connect_mut(|c| {
            c.update(
                r#"CREATE FOREIGN DATA WRAPPER s3_vectors_wrapper
                     HANDLER s3_vectors_fdw_handler VALIDATOR s3_vectors_fdw_validator"#,
                None,
                &[],
            )
            .unwrap();
            c.update(
                r#"CREATE SERVER s3_vectors_server
                     FOREIGN DATA WRAPPER s3_vectors_wrapper
                     OPTIONS (
                       aws_access_key_id 'test',
                       aws_secret_access_key 'test',
                       endpoint_url 'http://localhost:4444',
                       batch_size '200'
                     )"#,
                None,
                &[],
            )
            .unwrap();
            c.update(r#"CREATE SCHEMA IF NOT EXISTS s3_vectors"#, None, &[])
                .unwrap();
            c.update(
                r#"IMPORT FOREIGN SCHEMA "my-vector-bucket" FROM SERVER s3_vectors_server INTO s3_vectors"#,
                None,
                &[],
            )
            .unwrap();

            let results = c
                .select(
                    "SELECT * FROM s3_vectors.my_vector_index ORDER BY key",
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("key").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec!["test-key1", "test-key2", "test-key3"]);

            let results = c
                .select(
                    r#"SELECT s3vec_distance(data) as distance, *
                    FROM s3_vectors.my_vector_index
                    WHERE data <==> '[1.2, -0.8, 2.9]'
                      AND metadata <==> '{"model": {"$eq": "test"}}'
                    ORDER BY 1"#,
                    None,
                    &[],
                )
                .unwrap()
                .filter_map(|r| r.get_by_name::<&str, _>("key").unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results, vec!["test-key2", "test-key1"]);

            c.update(
                r#"INSERT INTO s3_vectors.my_vector_index (key, data, metadata)
                    VALUES (
                        'test1',
                        '[1.0, 2.0, 1.0]',
                        '{"model": "test1", "dimensions": 3, "null_field": null, "bool_field": false, "float_field": 1.23, "array_field": [1, "two", {"three": 3}]}'::jsonb
                    )"#,
                None,
                &[],
            )
            .unwrap();

            c.update(
                r#"DELETE FROM s3_vectors.my_vector_index WHERE key = 'test-key1'"#,
                None,
                &[],
            )
            .unwrap();
        });
    }

    /// Start an unresponsive server and create a foreign table.
    #[cfg(test)]
    fn setup_unresponsive_server() -> UnresponsiveServer {
        let server = UnresponsiveServer::start();
        let port = server.port;

        server.execute(
            r#"CREATE FOREIGN DATA WRAPPER s3_vectors_wrapper
                         HANDLER s3_vectors_fdw_handler VALIDATOR s3_vectors_fdw_validator"#,
        );

        server.execute(&format!(
            r#"CREATE SERVER s3_vectors_server
                         FOREIGN DATA WRAPPER s3_vectors_wrapper
                         OPTIONS (
                           aws_access_key_id 'test',
                           aws_secret_access_key 'test',
                           endpoint_url 'http://127.0.0.1:{port}',
                           batch_size '200'
                         )"#
        ));

        server.execute(
            r#"
                  CREATE FOREIGN TABLE s3_vectors_table (
                    key text not null,
                    data s3vec not null,
                    metadata jsonb
                  )
                  SERVER s3_vectors_server
                  OPTIONS (
                    bucket_name 'my-vector-bucket',
                    index_name 'my-vector-index',
                    rowid_column 'key'
                  )
             "#,
        );

        server
    }

    #[test]
    #[ignore = "backend gets stuck due to blocking I/O"]
    fn s3vectors_backend_cancellable() {
        let server = setup_unresponsive_server();
        server.assert_cancellable("SELECT * from s3_vectors_table");
    }

    #[test]
    #[ignore = "backend gets stuck due to blocking I/O"]
    fn s3vectors_backend_terminable() {
        let server = setup_unresponsive_server();
        server.assert_terminable("SELECT * from s3_vectors_table");
    }

    #[test]
    #[ignore = "backend gets stuck due to blocking I/O"]
    fn s3vectors_backend_statement_timeout() {
        let server = setup_unresponsive_server();
        server.assert_statement_timeout("SELECT * from s3_vectors_table");
    }

    #[test]
    #[ignore = "backend gets stuck due to blocking I/O"]
    fn s3vectors_insert_backend_cancellable() {
        let server = setup_unresponsive_server();
        server.assert_cancellable(
            "INSERT INTO s3_vectors_table (key, data) VALUES ('k', '[1.0, 2.0, 1.0]')",
        );
    }

    #[test]
    #[ignore = "backend gets stuck due to blocking I/O"]
    fn s3vectors_insert_backend_terminable() {
        let server = setup_unresponsive_server();
        server.assert_terminable(
            "INSERT INTO s3_vectors_table (key, data) VALUES ('k', '[1.0, 2.0, 1.0]')",
        );
    }

    #[test]
    #[ignore = "backend gets stuck due to blocking I/O"]
    fn s3vectors_insert_backend_statement_timeout() {
        let server = setup_unresponsive_server();
        server.assert_statement_timeout(
            "INSERT INTO s3_vectors_table (key, data) VALUES ('k', '[1.0, 2.0, 1.0]')",
        );
    }
}
