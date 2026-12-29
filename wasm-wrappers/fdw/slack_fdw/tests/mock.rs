//! Mock tests for the Slack FDW.

#[path = "../../../../wrappers/tests/utils/mod.rs"]
mod utils;

use postgres::Client;

const SLACK_API_TOKEN: &str = "xoxb-test";

// Creates a slack_fdw server, schema and foreign tables named after `name`,
// which must be unique per test so tests can run in parallel
fn setup(client: &mut Client, name: &str, token: &str) {
    utils::require_wiremock();
    utils::create_wrappers_extension();
    utils::create_foreign_data_wrapper("wasm_fdw");
    let server = format!("slack_test_server_{name}");
    let schema = format!("slack_test_{name}");
    client
        .batch_execute(&format!(
            r#"
        drop server if exists {server} cascade;
        create server {server}
          foreign data wrapper wasm_fdw
          options (
            fdw_package_url '{package_url}',
            fdw_package_name 'supabase:slack-fdw',
            fdw_package_version '>=0.1.0',
            api_url '{api_url}',
            api_token '{token}'
          );
        create schema if not exists {schema};
        set search_path = {schema}, public;

        create foreign table channels (id text, name text, created bigint)
          server {server} options (resource 'channels');
        create foreign table channels_extra (id text, extra text)
          server {server} options (resource 'channels');
        create foreign table messages (ts text, channel_id text, text text)
          server {server} options (resource 'messages');
        create foreign table users (id text, real_name text, email text)
          server {server} options (resource 'users');
        create foreign table usergroups (id text, handle text)
          server {server} options (resource 'usergroups');
        create foreign table usergroup_members (usergroup_handle text, user_id text)
          server {server} options (resource 'usergroup_members');
        create foreign table files (id text, mimetype text)
          server {server} options (resource 'files');
        create foreign table team_info (id text, email_domain text)
          server {server} options (resource 'team-info');
        "#,
            package_url = utils::wasm_package_url("slack_fdw"),
            api_url = utils::wiremock_url("slack"),
        ))
        .expect("set up Slack server");
}

// First column of every row
fn strings(client: &mut Client, sql: &str) -> Vec<Option<String>> {
    client
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| r.get(0))
        .collect()
}

// --- normal behaviour (mock.json) ---

#[test]
fn select_channels_subset() {
    let mut client = utils::connect();
    setup(&mut client, "select_channels_subset", SLACK_API_TOKEN);

    let rows = client
        .query("select id, name from channels order by id", &[])
        .unwrap();
    let names: Vec<String> = rows.iter().map(|r| r.get(1)).collect();
    assert_eq!(names, ["general", "random"]);
}

#[test]
fn select_channels_reordered() {
    let mut client = utils::connect();
    setup(&mut client, "select_channels_reordered", SLACK_API_TOKEN);

    let row = client
        .query_one("select name, id from channels where id = 'C001'", &[])
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "general");
    assert_eq!(row.get::<_, String>(1), "C001");
}

#[test]
fn select_unknown_column_is_null() {
    let mut client = utils::connect();
    setup(
        &mut client,
        "select_unknown_column_is_null",
        SLACK_API_TOKEN,
    );

    assert_eq!(
        strings(
            &mut client,
            "select extra from channels_extra where id = 'C001'"
        ),
        [None]
    );
}

#[test]
fn select_count_without_columns() {
    let mut client = utils::connect();
    setup(&mut client, "select_count_without_columns", SLACK_API_TOKEN);

    let row = client
        .query_one("select count(*) from channels", &[])
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 2);
}

#[test]
fn select_messages_subset() {
    let mut client = utils::connect();
    setup(&mut client, "select_messages_subset", SLACK_API_TOKEN);

    assert_eq!(
        strings(
            &mut client,
            "select text from messages where channel_id = 'C001'"
        ),
        [Some("hello".to_owned())]
    );
}

#[test]
fn select_users_subset() {
    let mut client = utils::connect();
    setup(&mut client, "select_users_subset", SLACK_API_TOKEN);

    assert_eq!(
        strings(&mut client, "select email from users where id = 'U001'"),
        [Some("alice@example.com".to_owned())]
    );
}

#[test]
fn select_usergroups_subset() {
    let mut client = utils::connect();
    setup(&mut client, "select_usergroups_subset", SLACK_API_TOKEN);

    assert_eq!(
        strings(&mut client, "select handle from usergroups"),
        [Some("admins".to_owned())]
    );
}

#[test]
fn select_usergroup_members_subset() {
    let mut client = utils::connect();
    setup(
        &mut client,
        "select_usergroup_members_subset",
        SLACK_API_TOKEN,
    );

    assert_eq!(
        strings(
            &mut client,
            "select usergroup_handle, user_id from usergroup_members order by user_id"
        ),
        [Some("admins".to_owned()), Some("admins".to_owned())]
    );
}

#[test]
fn select_files_subset() {
    let mut client = utils::connect();
    setup(&mut client, "select_files_subset", SLACK_API_TOKEN);

    assert_eq!(
        strings(&mut client, "select mimetype from files"),
        [Some("text/plain".to_owned())]
    );
}

#[test]
fn select_team_info_subset() {
    let mut client = utils::connect();
    setup(&mut client, "select_team_info_subset", SLACK_API_TOKEN);

    assert_eq!(
        strings(&mut client, "select email_domain from team_info"),
        [Some("acme.com".to_owned())]
    );
}

// --- HTTP errors and unexpected responses (errors.json) ---

#[test]
fn slack_api_error() {
    let mut client = utils::connect();
    setup(&mut client, "slack_api_error", "xoxb-error-invalid-auth");

    let err = utils::expect_error(&mut client, "select id from channels");
    assert!(err.contains("Slack API error: invalid_auth"), "{err}");
}

#[test]
fn unauthorized() {
    let mut client = utils::connect();
    setup(&mut client, "unauthorized", "xoxb-error-401");

    let err = utils::expect_error(&mut client, "select id from channels");
    assert!(err.contains("HTTP status error (401"), "{err}");
}

#[test]
fn server_error() {
    let mut client = utils::connect();
    setup(&mut client, "server_error", "xoxb-error-500");

    // Host retries 5xx 3 times, so this takes a few seconds
    let err = utils::expect_error(&mut client, "select id from channels");
    assert!(err.contains("HTTP status error (500"), "{err}");
}

#[test]
fn non_json_body() {
    let mut client = utils::connect();
    setup(&mut client, "non_json_body", "xoxb-error-bad-json");

    let err = utils::expect_error(&mut client, "select id from channels");
    assert!(err.contains("expected value"), "{err}");
}

#[test]
fn response_without_data() {
    let mut client = utils::connect();
    setup(&mut client, "response_without_data", "xoxb-error-no-data");

    let err = utils::expect_error(&mut client, "select id from channels");
    assert!(
        err.contains("Failed to parse channels from response"),
        "{err}"
    );
}

// --- option errors (no stub needed) ---

#[test]
fn invalid_token_format() {
    let mut client = utils::connect();
    setup(&mut client, "invalid_token_format", "not-a-slack-token");

    let err = utils::expect_error(&mut client, "select id from channels");
    assert!(err.contains("Invalid api_token format"), "{err}");
}

#[test]
fn messages_without_channel() {
    let mut client = utils::connect();
    setup(&mut client, "messages_without_channel", SLACK_API_TOKEN);

    let err = utils::expect_error(&mut client, "select ts from messages");
    assert!(
        err.contains("channel_id is required for querying messages"),
        "{err}"
    );
}
