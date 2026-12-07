// Allowing dead code because this helper is only used by
// FDW tests that opt into it, so it is unused in builds
// which don't enable any of those FDWs.
#![allow(dead_code)]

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
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    };

    use tokio_postgres::error::SqlState;

    /// A TCP server which listens on an available port but doesn't
    /// respond to anything. It doesn't read or write anything on the
    /// established connection. This is used during tests to simulate
    /// stuck remote servers, useful to test blocking I/O calls made
    /// by wrappers' FDWs and whether they can be cancelled or not.
    pub(crate) struct UnresponsiveServer {
        /// Port on which the server is listening
        pub(crate) port: u16,

        /// True when the client has connected, false otherwise
        client_connected: Arc<AtomicBool>,

        /// Database in which the test runs
        dbname: String,

        /// Tells the accept loop to stop and close all its connections
        stop: Arc<AtomicBool>,

        /// Handle of the accept loop thread, joined on drop
        acceptor: Option<JoinHandle<()>>,
    }

    impl UnresponsiveServer {
        /// Starts the server listening on an available port on the
        /// loopback and creates a database for the test.
        pub(crate) fn start() -> Self {
            Self::start_inner(None)
        }

        /// Like [`Self::start`], but the first connection receives
        /// `first_response` after its request headers are read; every
        /// later connection stalls. Used to get past an initial request
        /// (e.g. S3 `GetObject`) and stall on the following ones.
        /// `client_connected` is only set by the stalled connections.
        pub(crate) fn start_staged(first_response: &'static [u8]) -> Self {
            Self::start_inner(Some(first_response))
        }

        fn start_inner(first_response: Option<&'static [u8]>) -> Self {
            start_test_postgres();

            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();

            let client_connected = Arc::new(AtomicBool::new(false));
            let client_connected_clone = client_connected.clone();

            listener.set_nonblocking(true).unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let stop_clone = stop.clone();

            let acceptor = thread::spawn(move || {
                let mut streams = Vec::new();
                let mut first_pending = first_response;

                // Streams are dropped (closed) when the loop exits
                while !stop_clone.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            if let Some(resp) = first_pending.take() {
                                answer_first_request(&mut stream, resp);
                                streams.push(stream);
                                continue;
                            }

                            // Keep the streams around to avoid dropping the connections
                            streams.push(stream);

                            // Signal that the client has connected
                            client_connected_clone.store(true, Ordering::Release);
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(20));
                        }
                        Err(_) => break,
                    }
                }
            });

            let dbname = format!("unresponsive_server_{}_{port}", std::process::id());
            run_sql("postgres", &format!("CREATE DATABASE {dbname}")).unwrap();

            let server = UnresponsiveServer {
                port,
                client_connected,
                dbname,
                stop,
                acceptor: Some(acceptor),
            };
            server.execute("CREATE EXTENSION wrappers CASCADE");
            server
        }

        /// Runs the statements in the test's database.
        pub(crate) fn execute(&self, sql: &str) {
            run_sql(&self.dbname, sql).unwrap();
        }

        /// Runs the query and then cancels it by calling `pg_cancel_backend`
        /// to test that it can be cancelled.
        pub(crate) fn assert_cancellable(&self, query: &str) {
            let (query_result, session_reuse) = self.run_and_interrupt(query, Interrupt::Cancel);

            assert!(
                matches!(&query_result, Err(e) if e.code() == Some(&SqlState::QUERY_CANCELED)),
                "query should have been cancelled by pg_cancel_backend, got {query_result:?}"
            );

            // The session must stay usable after the cancel, i.e. the aborted
            // scan/modify state was cleaned up without breaking the backend.
            assert!(
                matches!(session_reuse, Some(Ok(1))),
                "session should be reusable after cancel, got {session_reuse:?}"
            );
        }

        /// Runs the query and then terminates the backend by calling
        /// `pg_terminate_backend` to test that it can be terminated.
        pub(crate) fn assert_terminable(&self, query: &str) {
            let (query_result, _) = self.run_and_interrupt(query, Interrupt::Terminate);

            assert!(
                matches!(&query_result, Err(e) if e.code() == Some(&SqlState::ADMIN_SHUTDOWN)),
                "backend should have been terminated by pg_terminate_backend, got {query_result:?}"
            );
        }

        /// Runs the query with a `statement_timeout` of `DEFAULT_STATEMENT_TIMEOUT`
        /// to test that the backend honours it while stuck on the unresponsive
        /// server.
        pub(crate) fn assert_statement_timeout(&self, query: &str) {
            self.assert_statement_timeout_after(query, DEFAULT_STATEMENT_TIMEOUT);
        }

        /// Runs the query with a `statement_timeout` of `timeout` argument
        /// to test that the backend honours it while stuck on the unresponsive
        /// server.
        pub(crate) fn assert_statement_timeout_after(&self, query: &str, timeout: Duration) {
            let (query_result, session_reuse) =
                self.run_and_interrupt(query, Interrupt::StatementTimeout(timeout));

            assert!(
                matches!(&query_result, Err(e) if e.code() == Some(&SqlState::QUERY_CANCELED)),
                "query should have been cancelled by statement_timeout, got {query_result:?}"
            );

            // Like a cancel, the session must stay usable after the timeout.
            assert!(
                matches!(session_reuse, Some(Ok(1))),
                "session should be reusable after statement_timeout, got {session_reuse:?}"
            );
        }

        /// Runs the query in one session and interrupts it. Interrupt can be
        /// `pg_cancel_backend` or `pg_terminate_backend` called from another
        /// session, or a `statement_timeout` set in the query's own session.
        /// If the backend doesn't interrupt the query within 10 seconds, the
        /// mock connections are closed to unblock it (instead of crashing the
        /// shared Postgres instance with a sigkill) and the test fails.
        ///
        /// Returns the query result.
        fn run_and_interrupt(
            &self,
            query: &str,
            interrupt: Interrupt,
        ) -> (
            Result<(), tokio_postgres::Error>,
            Option<Result<i32, tokio_postgres::Error>>,
        ) {
            // Run the query to interrupt in its own thread, as it blocks
            let (pid_sender, pid_receiver) = mpsc::channel();
            let (result_sender, result_receiver) = mpsc::channel();
            let query = query.to_string();
            let (port, user) = connection_params();
            let dbname = self.dbname.clone();
            thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(async move {
                    let (client, connection) = tokio_postgres::Config::new()
                        .host("127.0.0.1")
                        .port(port)
                        .user(&user)
                        .dbname(&dbname)
                        .connect(tokio_postgres::NoTls)
                        .await
                        .unwrap();
                    tokio::spawn(connection);

                    let pid: i32 = client
                        .query_one("SELECT pg_backend_pid()", &[])
                        .await
                        .unwrap()
                        .get(0);
                    if let Some(timeout) = interrupt.statement_timeout() {
                        client
                            .batch_execute(&format!(
                                "SET statement_timeout = {}",
                                timeout.as_millis()
                            ))
                            .await
                            .unwrap();
                    }
                    pid_sender.send(pid).unwrap();

                    let result = client.batch_execute(&query).await;
                    // Reuse the same session to check it survived the interrupt
                    let reuse = client.query_one("SELECT 1", &[]).await.map(|r| r.get(0));
                    let _ = result_sender.send((result, reuse));
                });
            });
            let pid = pid_receiver
                .recv()
                .expect("failed to connect to the test database");

            // Make sure the query is stuck before trying to interrupt it
            let deadline = Instant::now() + Duration::from_secs(10);
            while !self.client_connected.load(Ordering::Acquire) {
                match result_receiver.try_recv() {
                    Ok(result) => {
                        panic!("query finished before connecting to the server: {result:?}")
                    }
                    Err(mpsc::TryRecvError::Disconnected) => {
                        panic!("query thread exited before connecting to the server")
                    }
                    Err(mpsc::TryRecvError::Empty) => {}
                }
                if Instant::now() >= deadline {
                    // Unblock the query if it is stuck somewhere else
                    self.stop.store(true, Ordering::Release);
                    panic!("query didn't connect to the server within 10 seconds");
                }
                thread::sleep(Duration::from_millis(100));
            }

            // Actually send the interrupt command. A statement timeout fires
            // on its own, so there is nothing to send for it.
            if let Some(function) = interrupt.sql_function() {
                let sent: bool = pgrx_tests::client()
                    .unwrap()
                    .0
                    .query_one(&format!("SELECT {function}($1)"), &[&pid])
                    .unwrap()
                    .get(0);
                assert!(sent, "{function}({pid}) returned false");
            }

            // Wait for the interrupt to succeed for 10 seconds. After that,
            // close the mock connections so the backend's blocking I/O fails
            // and the test doesn't hang, without crashing the shared instance.
            match result_receiver.recv_timeout(Duration::from_secs(10)) {
                Ok((result, reuse)) => (result, Some(reuse)),
                Err(_) => {
                    self.stop.store(true, Ordering::Release);
                    let _ = result_receiver.recv_timeout(Duration::from_secs(10));
                    panic!("backend {pid} was not interrupted within 10 seconds");
                }
            }
        }
    }

    impl Drop for UnresponsiveServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
            if let Some(acceptor) = self.acceptor.take() {
                let _ = acceptor.join();
            }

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

    /// Reads one request's headers from the stream and writes `response`.
    /// The stream is then kept open and never written to again.
    fn answer_first_request(stream: &mut std::net::TcpStream, response: &[u8]) {
        use std::io::{Read, Write};
        let _ = stream.set_nonblocking(false);
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let mut buf = Vec::new();
        let mut chunk = [0u8; 1024];
        while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
            match stream.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
            }
        }
        let _ = stream.write_all(response);
        let _ = stream.flush();
    }

    const DEFAULT_STATEMENT_TIMEOUT: Duration = Duration::from_secs(2);

    /// How a backend is interrupted
    #[derive(Clone, Copy)]
    enum Interrupt {
        /// Backend is interrupted by calling `pg_cancel_backend`
        Cancel,
        /// Backend is interrupted by calling `pg_terminate_backend`
        Terminate,
        /// Backend is interrupted by its own `statement_timeout` expiring
        StatementTimeout(Duration),
    }

    impl Interrupt {
        /// Return the sql function name used to interrupt a backend, if any
        fn sql_function(self) -> Option<&'static str> {
            match self {
                Interrupt::Cancel => Some("pg_cancel_backend"),
                Interrupt::Terminate => Some("pg_terminate_backend"),
                Interrupt::StatementTimeout(_) => None,
            }
        }

        /// Return the `statement_timeout` to set before running the query, if any.
        /// It must be long enough for the query to reach the unresponsive server.
        fn statement_timeout(self) -> Option<Duration> {
            match self {
                Interrupt::StatementTimeout(timeout) => Some(timeout),
                Interrupt::Cancel | Interrupt::Terminate => None,
            }
        }
    }

    /// Return the port and current user of the test Postgres instance
    fn connection_params() -> (u16, String) {
        let mut admin = pgrx_tests::client().unwrap().0;
        let port: String = admin
            .query_one("SELECT current_setting('port')", &[])
            .unwrap()
            .get(0);
        let user: String = admin
            .query_one("SELECT current_user::text", &[])
            .unwrap()
            .get(0);
        (port.parse().unwrap(), user)
    }

    /// Synchronously run `sql` in `dbname` on the test Postgres instance
    fn run_sql(dbname: &str, sql: &str) -> Result<(), tokio_postgres::Error> {
        let (port, user) = connection_params();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (client, connection) = tokio_postgres::Config::new()
                    .host("127.0.0.1")
                    .port(port)
                    .user(&user)
                    .dbname(dbname)
                    .connect(tokio_postgres::NoTls)
                    .await?;
                tokio::spawn(connection);
                client.batch_execute(sql).await
            })
    }

    /// Since pgrx doesn't expose an API to just start a Postgres instance
    /// without running a test, we create an empty pg_test and run that to
    /// get a Postgres instance as a side effect of running that test.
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
