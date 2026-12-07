//! Mock tests for the Cal.com FDW.

#[path = "../../../../wrappers/tests/utils/mod.rs"]
mod utils;

use postgres::Client;

const CAL_FDW_API_KEY: &str = "1234567890";

// Creates a cal_fdw server and schema named after `name`, which must be unique
// per test, so tests can run in parallel without blocking each other.
// Returns the server name.
fn setup(client: &mut Client, name: &str, api_key: &str) -> String {
    utils::require_wiremock();
    utils::create_wrappers_extension();
    utils::create_foreign_data_wrapper("wasm_fdw");
    let server = format!("cal_test_server_{name}");
    client
        .batch_execute(&format!(
            r#"
        drop server if exists {server} cascade;
        create server {server}
          foreign data wrapper wasm_fdw
          options (
            fdw_package_url '{package_url}',
            fdw_package_name 'supabase:cal-fdw',
            fdw_package_version '>=0.1.0',
            api_url '{api_url}',
            api_key '{api_key}'
          );
        create schema if not exists cal_test_{name};
        set search_path = cal_test_{name}, public;
        import foreign schema cal from server {server} into cal_test_{name};
        "#,
            package_url = utils::wasm_package_url("cal_fdw"),
            api_url = utils::wiremock_url("cal"),
        ))
        .expect("set up Cal server");
    server
}

// --- normal behaviour (mock.json) ---

#[test]
fn import_foreign_schema() {
    let mut client = utils::connect();
    setup(&mut client, "import_foreign_schema", CAL_FDW_API_KEY);

    let rows = client
        .query(
            "select c.relname::text
               from pg_foreign_table ft
               join pg_class c on c.oid = ft.ftrelid
              where c.relnamespace = current_schema()::regnamespace
              order by 1",
            &[],
        )
        .unwrap();
    let tables: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(
        tables,
        [
            "bookings",
            "calendars",
            "conferencing",
            "event_types",
            "my_profile",
            "schedules"
        ]
    );
}

#[test]
fn select_my_profile() {
    let mut client = utils::connect();
    setup(&mut client, "select_my_profile", CAL_FDW_API_KEY);

    let rows = client
        .query(
            "select id, username, email, attrs->>'timeZone' from my_profile",
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.get::<_, i64>(0), 1234567);
    assert_eq!(row.get::<_, String>(1), "test");
    assert_eq!(row.get::<_, String>(2), "test@test.com");
    assert_eq!(row.get::<_, String>(3), "Australia/Sydney");
}

#[test]
fn select_event_types() {
    let mut client = utils::connect();
    setup(&mut client, "select_event_types", CAL_FDW_API_KEY);

    let rows = client
        .query(
            "select et->>'slug'
               from event_types,
                    jsonb_array_elements(attrs->'eventTypeGroups'->0->'eventTypes') et
              order by 1",
            &[],
        )
        .unwrap();
    let slugs: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(slugs, ["15min", "30min"]);

    let rows = client.query("select 1 from event_types", &[]).unwrap();
    assert_eq!(rows.len(), 1);
}

#[test]
fn select_bookings() {
    let mut client = utils::connect();
    setup(&mut client, "select_bookings", CAL_FDW_API_KEY);

    let rows = client
        .query(
            "select attrs->'bookings'->0->>'uid',
                    attrs->'bookings'->0->>'status',
                    (attrs->>'totalCount')::int
               from bookings",
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.get::<_, String>(0), "booking-103");
    assert_eq!(row.get::<_, String>(1), "ACCEPTED");
    assert_eq!(row.get::<_, i32>(2), 1);
}

#[test]
fn select_schedules() {
    let mut client = utils::connect();
    setup(&mut client, "select_schedules", CAL_FDW_API_KEY);

    let rows = client
        .query("select id, name, attrs->>'timeZone' from schedules", &[])
        .unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.get::<_, i64>(0), 123456);
    assert_eq!(row.get::<_, String>(1), "Working Hours");
    assert_eq!(row.get::<_, String>(2), "Australia/Sydney");
}

#[test]
fn select_calendars() {
    let mut client = utils::connect();
    setup(&mut client, "select_calendars", CAL_FDW_API_KEY);

    let rows = client
        .query(
            "select attrs->'destinationCalendar'->>'externalId' from calendars",
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "test@test.com");
}

#[test]
fn select_conferencing() {
    let mut client = utils::connect();
    setup(&mut client, "select_conferencing", CAL_FDW_API_KEY);

    let rows = client
        .query(
            "select id, attrs->>'type' from conferencing order by id",
            &[],
        )
        .unwrap();
    let apps: Vec<(i64, String)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(
        apps,
        [(1, "google_video".to_owned()), (2, "zoom_video".to_owned())]
    );
}

#[test]
fn insert_booking() {
    let mut client = utils::connect();
    setup(&mut client, "insert_booking", CAL_FDW_API_KEY);

    let inserted = client
        .execute(
            r#"insert into bookings (attrs) values ('{
                 "start": "2024-12-12T10:00:00Z",
                 "eventTypeId": 1,
                 "attendee": {
                   "name": "Alice",
                   "email": "alice@test.com",
                   "timeZone": "Australia/Sydney"
                 }
               }')"#,
            &[],
        )
        .expect("insert booking");
    assert_eq!(inserted, 1);
}

// --- unsupported operations ---

#[test]
fn unsupported_modifications() {
    let mut client = utils::connect();
    let server = setup(&mut client, "unsupported_modifications", CAL_FDW_API_KEY);

    let err = utils::expect_error(&mut client, "update bookings set attrs = '{}'");
    assert!(
        err.contains("update on foreign table is not supported"),
        "{err}"
    );

    let err = utils::expect_error(&mut client, "delete from bookings");
    assert!(
        err.contains("delete on foreign table is not supported"),
        "{err}"
    );

    client
        .batch_execute(&format!(
            "create foreign table writable_schedules (attrs jsonb)
           server {server} options (object 'schedules', rowid_column 'attrs')"
        ))
        .unwrap();
    let err = utils::expect_error(
        &mut client,
        "insert into writable_schedules (attrs) values ('{}')",
    );
    assert!(
        err.contains("only insert on foreign table 'bookings' is supported"),
        "{err}"
    );
}

#[test]
fn unknown_object() {
    let mut client = utils::connect();
    let server = setup(&mut client, "unknown_object", CAL_FDW_API_KEY);

    client
        .batch_execute(&format!(
            "create foreign table unknown_object (attrs jsonb)
           server {server} options (object 'unknown')"
        ))
        .unwrap();
    let err = utils::expect_error(&mut client, "select * from unknown_object");
    assert!(err.contains("object unknown is not supported"), "{err}");
}

#[test]
fn unsupported_column() {
    let mut client = utils::connect();
    let server = setup(&mut client, "unsupported_column", CAL_FDW_API_KEY);

    client
        .batch_execute(&format!(
            "create foreign table profile_with_foo (id bigint, foo text)
           server {server} options (object 'my_profile')"
        ))
        .unwrap();
    let err = utils::expect_error(&mut client, "select * from profile_with_foo");
    assert!(
        err.contains("target column name foo is not supported"),
        "{err}"
    );
}

// --- HTTP errors and unexpected responses (errors.json) ---

#[test]
fn unauthorized() {
    let mut client = utils::connect();
    setup(&mut client, "unauthorized", "error-401");

    let err = utils::expect_error(&mut client, "select * from my_profile");
    assert!(err.contains("HTTP status error (401"), "{err}");
}

#[test]
fn server_error() {
    let mut client = utils::connect();
    setup(&mut client, "server_error", "error-500");

    // The wrappers HTTP client retries 5xx responses 3 times before giving up,
    // so this takes a few seconds.
    let err = utils::expect_error(&mut client, "select * from my_profile");
    assert!(err.contains("HTTP status error (500"), "{err}");
}

#[test]
fn insert_rejected() {
    let mut client = utils::connect();
    setup(&mut client, "insert_rejected", "error-400");

    // Cal rejects attendee emails whose domain can't receive mail.
    let err = utils::expect_error(
        &mut client,
        r#"insert into bookings (attrs) values ('{
             "start": "2024-12-12T10:00:00Z",
             "eventTypeId": 1,
             "attendee": {
               "name": "Alice",
               "email": "alice@test.com",
               "timeZone": "Australia/Sydney"
             }
           }')"#,
    );
    assert!(err.contains("HTTP status error (400"), "{err}");
    assert!(
        err.contains("This email address cannot receive mail"),
        "{err}"
    );
}

#[test]
fn html_error_page() {
    let mut client = utils::connect();
    setup(&mut client, "html_error_page", "error-html");

    // A proxy in front of Cal answers with an HTML page. The error should report
    // the HTTP status, not that the body isn't JSON.
    let err = utils::expect_error(&mut client, "select * from my_profile");
    assert!(err.contains("HTTP status error (502"), "{err}");
}

#[test]
fn empty_error_body() {
    let mut client = utils::connect();
    setup(&mut client, "empty_error_body", "error-empty");

    let err = utils::expect_error(&mut client, "select * from my_profile");
    assert!(err.contains("HTTP status error (410"), "{err}");
}

#[test]
fn response_without_data() {
    let mut client = utils::connect();
    setup(&mut client, "response_without_data", "no-data");

    let err = utils::expect_error(&mut client, "select * from my_profile");
    assert!(err.contains("cannot get query result data"), "{err}");
}

#[test]
fn missing_field() {
    let mut client = utils::connect();
    setup(&mut client, "missing_field", "missing-field");

    // A field missing from the response is an error, not NULL.
    let err = utils::expect_error(&mut client, "select id, email from my_profile");
    assert!(err.contains("source column 'email' not found"), "{err}");
}

#[test]
fn statement_timeout() {
    let mut client = utils::connect();
    setup(&mut client, "statement_timeout", "error-slow");

    // Set `statement_timeout = 2s` while stub response is delayed after 10s.
    client
        .batch_execute("set statement_timeout = '2s'")
        .unwrap();
    let err = utils::expect_error(&mut client, "select * from my_profile");
    assert!(
        err.contains("canceling statement due to statement timeout"),
        "{err}"
    );
}
