// Allowing dead code because this helper is only used by
// FDW tests that opt into it, so it is unused in builds
// which don't enable any of those FDWs.
#![allow(dead_code)]

// The server and the client sessions live in the test process and talk
// to the pgrx test instance through `pgrx_tests`, a dev-dependency, so
// they are only built for unit tests.
#[cfg(test)]
#[allow(unused_imports)]
pub(crate) use server::UnresponsiveServer;

#[cfg(test)]
mod server {
    use std::{
        net::TcpListener,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
            mpsc,
        },
        thread,
        time::Duration,
    };

    use postgres::{Client, error::SqlState};

    /// A TCP server which listens on an available port but doesn't
    /// respond to anything. It doesn't read or write anything on the
    /// established connection. This is used during tests to simulate
    /// stuck remote servers, useful to test blocking I/O calls made
    /// by wrappers' FDWs and whether they can be cancelled or not.
    ///
    /// Everything here runs in the test process and drives the
    /// Postgres instance under test as an ordinary client: one session
    /// runs the query which gets stuck and another one interrupts it.
    /// Each server gets its own database, dropped along with it, so
    /// tests don't interfere with each other.
    pub(crate) struct UnresponsiveServer {
        /// Port on which the server is listening
        pub(crate) port: u16,

        /// True when the client has connected, false otherwise
        client_connected: Arc<AtomicBool>,

        /// Database in which the test runs
        dbname: String,
    }

    impl UnresponsiveServer {
        /// Starts the server listening on an available port on the
        /// loopback and creates a database for the test.
        pub(crate) fn start() -> Self {
            start_test_postgres();

            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();

            let client_connected = Arc::new(AtomicBool::new(false));
            let client_connected_clone = client_connected.clone();

            thread::spawn(move || {
                let mut streams = Vec::new();

                for stream in listener.incoming() {
                    let stream = stream.unwrap();

                    // Keep the streams around to avoid dropping the connections
                    streams.push(stream);

                    // Signal that the client has connected
                    client_connected_clone.store(true, Ordering::Release);
                }
            });

            let dbname = format!("unresponsive_server_{}_{port}", std::process::id());
            admin_client()
                .batch_execute(&format!("CREATE DATABASE {dbname}"))
                .unwrap();

            let server = UnresponsiveServer {
                port,
                client_connected,
                dbname,
            };
            server.execute("CREATE EXTENSION wrappers CASCADE");
            server
        }

        /// Runs the statements in the test's database.
        pub(crate) fn execute(&self, sql: &str) {
            self.client().batch_execute(sql).unwrap();
        }

        /// Runs the query and then cancels it by calling `pg_cancel_backend`
        /// to test that it can be cancelled.
        pub(crate) fn assert_cancellable(&self, query: &str) {
            let query_result = self.run_and_interrupt(query, Interrupt::Cancel);

            assert!(
                matches!(&query_result, Err(e) if e.code() == Some(&SqlState::QUERY_CANCELED)),
                "query should have been cancelled by pg_cancel_backend, got {query_result:?}"
            );
        }

        /// Runs the query and then terminates the backend by calling
        /// `pg_terminate_backend` to test that it can be terminated.
        pub(crate) fn assert_terminable(&self, query: &str) {
            let query_result = self.run_and_interrupt(query, Interrupt::Terminate);

            assert!(
                matches!(&query_result, Err(e) if e.code() == Some(&SqlState::ADMIN_SHUTDOWN)),
                "backend should have been terminated by pg_terminate_backend, got {query_result:?}"
            );
        }

        /// Runs the query in one session and interrupts it from another one.
        /// Interrupt can be either `pg_cancel_backend` or `pg_terminate_backend`.
        /// If the backend doesn't interrupt the query within 10 seconds it
        /// is sigkilled to avoid hanging the test indefinitely.
        ///
        /// Returns the query result.
        fn run_and_interrupt(
            &self,
            query: &str,
            interrupt: Interrupt,
        ) -> Result<(), postgres::Error> {
            let mut client = self.client();
            let pid: i32 = client
                .query_one("SELECT pg_backend_pid()", &[])
                .unwrap()
                .get(0);

            // Run the query to interrupt in its own thread, as it blocks
            let (result_sender, query_result) = mpsc::channel();
            let query = query.to_string();
            thread::spawn(move || {
                let _ = result_sender.send(client.batch_execute(&query));
            });

            // Make sure the query is stuck before trying to interrupt it
            while !self.client_connected.load(Ordering::Acquire) {
                if let Ok(result) = query_result.try_recv() {
                    panic!("query finished before connecting to the server: {result:?}");
                }
                thread::sleep(Duration::from_millis(100));
            }

            // Actually send the interrupt command
            let sent: bool = admin_client()
                .query_one(&format!("SELECT {}($1)", interrupt.sql_function()), &[&pid])
                .unwrap()
                .get(0);
            assert!(sent, "{}({pid}) returned false", interrupt.sql_function());

            // Wait for the interrupt to succeed for 10 seconds and sigkill
            // the backend after that to avoid hanging the test indefinitely
            query_result
                .recv_timeout(Duration::from_secs(10))
                .unwrap_or_else(|_| {
                    unsafe { libc::kill(pid, libc::SIGKILL) };
                    query_result.recv().unwrap()
                })
        }

        /// Connects to the test's database.
        fn client(&self) -> Client {
            let mut admin = admin_client();
            let port: String = admin
                .query_one("SELECT current_setting('port')", &[])
                .unwrap()
                .get(0);
            let user: String = admin
                .query_one("SELECT current_user::text", &[])
                .unwrap()
                .get(0);

            postgres::Config::new()
                .host("127.0.0.1")
                .port(port.parse().unwrap())
                .user(&user)
                .dbname(&self.dbname)
                .connect(postgres::NoTls)
                .unwrap()
        }
    }

    impl Drop for UnresponsiveServer {
        fn drop(&mut self) {
            // Don't panic here: this also runs while unwinding from a failed
            // assertion, when Postgres may be recovering from a sigkilled backend
            if let Ok((mut admin, _)) = pgrx_tests::client() {
                let _ = admin.batch_execute(&format!(
                    "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                    self.dbname
                ));
            }
        }
    }

    /// How a backend is interrupted
    #[derive(Clone, Copy)]
    enum Interrupt {
        /// Backend is interrupted by calling `pg_cancel_backend`
        Cancel,
        /// Backend is interrupted by calling `pg_terminate_backend`
        Terminate,
    }

    impl Interrupt {
        /// Return the sql function name used to interrupt a backend
        fn sql_function(self) -> &'static str {
            match self {
                Interrupt::Cancel => "pg_cancel_backend",
                Interrupt::Terminate => "pg_terminate_backend",
            }
        }
    }

    /// Connects to the default database of the pgrx test instance.
    fn admin_client() -> Client {
        pgrx_tests::client().unwrap().0
    }

    /// Starts the pgrx test instance if it isn't running yet. pgrx-tests
    /// only starts it when running a `#[pg_test]`, so this runs an empty one.
    fn start_test_postgres() {
        pgrx_tests::run_test(
            "unresponsive_server_start",
            None,
            crate::pg_test::postgresql_conf_options(),
        )
        .unwrap();
    }
}

#[pgrx::pg_schema]
mod tests {
    use pgrx::pg_test;

    /// Empty test used to start the pgrx test instance, see `start_test_postgres`.
    #[pg_test]
    fn unresponsive_server_start() {}
}
