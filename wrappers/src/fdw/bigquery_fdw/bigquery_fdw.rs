use crate::stats;
use gcp_bigquery_client::{
    Client,
    client_builder::ClientBuilder,
    model::{
        get_query_results_parameters::GetQueryResultsParameters, job_reference::JobReference,
        query_request::QueryRequest, query_response::ResultSet,
        table_data_insert_all_request::TableDataInsertAllRequest,
    },
};
use pgrx::prelude::{AnyNumeric, Date, PgSqlErrorCode, Timestamp};
use pgrx::{JsonB, pg_sys};
use serde_json::json;
use std::collections::HashMap;
use std::str::FromStr;

use crate::setup_rustls_default_crypto_provider;
use supabase_wrappers::prelude::*;

pub(crate) struct BigQueryCellFormatter;

impl CellFormatter for BigQueryCellFormatter {
    fn sanitize(&self, s: &str) -> String {
        // The backslash must be replaced first
        s.replace('\\', "\\\\")
            .replace('\'', "\\'")
            .replace('\n', "\\n")
            .replace('\r', "\\r")
    }
    fn fmt_cell(&mut self, cell: &Cell) -> String {
        match cell {
            Cell::String(v) => format!("'{}'", self.sanitize(v)),
            Cell::Json(v) => format!("parse_json('{}')", self.sanitize(&v.0.to_string())),
            Cell::StringArray(v) => {
                let res = v
                    .iter()
                    .map(|e| match e {
                        Some(val) => format!("'{}'", self.sanitize(val)),
                        None => "null".to_owned(),
                    })
                    .collect::<Vec<String>>()
                    .join(",");
                format!("[{res}]")
            }
            _ => format!("{cell}"),
        }
    }
}

#[wrappers_fdw(
    version = "0.1.7",
    author = "Supabase",
    website = "https://github.com/supabase/wrappers/tree/main/wrappers/src/fdw/bigquery_fdw",
    error_type = "BigQueryFdwError"
)]
pub(crate) struct BigQueryFdw {
    rt: supabase_wrappers::runtime::Runtime,
    client: Option<Client>,
    project_id: String,
    dataset_id: String,
    table: String,
    rowid_col: String,
    tgt_cols: Vec<Column>,
    job_ref: Option<JobReference>,
    page_token: Option<String>,
    scan_result: Option<ResultSet>,
    auth_mock: Option<GoogleAuthMock>,
}

impl BigQueryFdw {
    const FDW_NAME: &'static str = "BigQueryFdw";

    // Resolve the FROM clause source for the deparsed remote SQL: either a
    // sub-query in parentheses (passed through verbatim), or the
    // backtick-quoted `project.dataset.table`.
    fn resolved_table(&self) -> String {
        if self.table.starts_with('(') {
            self.table.clone()
        } else {
            format!("`{}.{}.{}`", self.project_id, self.dataset_id, self.table)
        }
    }

    fn deparse_aggregate(
        &self,
        aggregates: &[Aggregate],
        group_by: &[Column],
        quals: &[Qual],
    ) -> String {
        // SELECT: group-by columns first, then aggregate expressions with
        // their aliases. BigQuery's standard SQL is compatible with the
        // default deparse output (e.g. `COUNT(*) AS agg_1`,
        // `SUM(col) AS agg_2`, `COUNT(DISTINCT col) AS agg_3`).
        let mut select_items: Vec<String> = group_by.iter().map(|c| c.name.clone()).collect();
        for agg in aggregates {
            select_items.push(agg.deparse_with_alias());
        }

        let mut sql = format!(
            "select {} from {}",
            select_items.join(", "),
            self.resolved_table()
        );

        if !quals.is_empty() {
            let mut fmt = BigQueryCellFormatter;
            let cond = quals
                .iter()
                .map(|q| q.deparse_with_fmt(&mut fmt))
                .collect::<Vec<String>>()
                .join(" and ");
            if !cond.is_empty() {
                sql.push_str(&format!(" where {cond}"));
            }
        }

        if !group_by.is_empty() {
            let cols = group_by
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            sql.push_str(&format!(" group by {cols}"));
        }

        sql
    }

    fn deparse(
        &self,
        quals: &[Qual],
        columns: &[Column],
        sorts: &[Sort],
        limit: &Option<Limit>,
    ) -> String {
        let tgts = if columns.is_empty() {
            "*".to_string()
        } else {
            columns
                .iter()
                .map(|c| c.name.clone())
                .collect::<Vec<String>>()
                .join(", ")
        };
        let table = self.resolved_table();

        let mut sql = if quals.is_empty() {
            format!("select {tgts} from {table}")
        } else {
            let mut fmt = BigQueryCellFormatter;
            let cond = quals
                .iter()
                .map(|q| q.deparse_with_fmt(&mut fmt))
                .collect::<Vec<String>>()
                .join(" and ");
            format!("select {tgts} from {table} where {cond}")
        };

        // push down sorts
        if !sorts.is_empty() {
            let order_by = sorts
                .iter()
                .map(|sort| sort.deparse())
                .collect::<Vec<String>>()
                .join(", ");
            sql.push_str(&format!(" order by {order_by}"));
        }

        // push down limits
        // Note: Postgres will take limit and offset locally after reading rows
        // from remote, so we calculate the real limit and only use it without
        // pushing down offset.
        if let Some(limit) = limit {
            let real_limit = limit.offset + limit.count;
            sql.push_str(&format!(" limit {real_limit}"));
        }

        sql
    }

    // Issue a query against BigQuery and stash the result + pagination tokens
    // on `self`. Shared between begin_scan and begin_aggregate_scan; both
    // produce a SQL string and then iterate the same way through iter_scan.
    fn run_query(&mut self, sql: String, options: &HashMap<String, String>) {
        let location = options
            .get("location")
            .map(|t| t.to_owned())
            .unwrap_or_else(|| "US".to_string());

        let mut timeout: i32 = 30_000;
        if let Some(timeout_str) = options.get("timeout") {
            match timeout_str.parse::<i32>() {
                Ok(t) => timeout = t,
                Err(_) => report_error(
                    PgSqlErrorCode::ERRCODE_FDW_ERROR,
                    format!("invalid timeout value: {timeout_str}"),
                ),
            }
        }

        if let Some(client) = &self.client {
            let mut req = QueryRequest::new(sql);
            req.location = Some(location);
            req.timeout_ms = Some(timeout);

            match self.rt.block_on(client.job().query(&self.project_id, req)) {
                Ok(resp) => {
                    if resp.job_complete == Some(false) {
                        report_error(
                            PgSqlErrorCode::ERRCODE_FDW_ERROR,
                            format!("query timeout {timeout}ms expired"),
                        );
                    } else {
                        let rows_in = resp
                            .total_rows
                            .as_ref()
                            .and_then(|v| v.parse::<i64>().ok())
                            .unwrap_or(0i64);
                        stats::inc_stats(Self::FDW_NAME, stats::Metric::RowsIn, rows_in);
                        stats::inc_stats(Self::FDW_NAME, stats::Metric::RowsOut, rows_in);
                        stats::inc_stats(
                            Self::FDW_NAME,
                            stats::Metric::BytesIn,
                            resp.total_bytes_processed
                                .as_ref()
                                .and_then(|v| v.parse::<i64>().ok())
                                .unwrap_or(0i64),
                        );
                        self.job_ref = resp.job_reference.clone();
                        self.page_token = resp.page_token.clone();
                        self.scan_result = Some(ResultSet::new_from_query_response(resp));
                    }
                }
                Err(err) => {
                    self.scan_result = None;
                    report_error(
                        PgSqlErrorCode::ERRCODE_FDW_ERROR,
                        format!("query failed: {err}"),
                    );
                }
            }
        }
    }

    // read one source row from result set and convert it to Postgres row
    fn extract_row(
        tgt_cols: &[Column],
        row: &mut Row,
        rs: &mut ResultSet,
    ) -> BigQueryFdwResult<bool> {
        if !rs.next_row() {
            return Ok(false);
        }

        // convert BigQuery field to Cell
        for tgt_col in tgt_cols {
            let cell = match tgt_col.type_oid {
                pg_sys::BOOLOID => rs.get_bool_by_name(&tgt_col.name)?.map(Cell::Bool),
                pg_sys::CHAROID => rs.get_i64_by_name(&tgt_col.name)?.map(|v| Cell::I8(v as _)),
                pg_sys::INT2OID => rs
                    .get_i64_by_name(&tgt_col.name)?
                    .map(|v| Cell::I16(v as _)),
                pg_sys::INT4OID => rs
                    .get_i64_by_name(&tgt_col.name)?
                    .map(|v| Cell::I32(v as _)),
                pg_sys::INT8OID => rs.get_i64_by_name(&tgt_col.name)?.map(Cell::I64),
                pg_sys::FLOAT4OID => rs
                    .get_f64_by_name(&tgt_col.name)?
                    .map(|v| Cell::F32(v as _)),
                pg_sys::FLOAT8OID => rs.get_f64_by_name(&tgt_col.name)?.map(Cell::F64),
                pg_sys::NUMERICOID => match rs.get_f64_by_name(&tgt_col.name)? {
                    Some(v) => Some(Cell::Numeric(AnyNumeric::try_from(v)?)),
                    None => None,
                },
                pg_sys::TEXTOID => rs.get_string_by_name(&tgt_col.name)?.map(Cell::String),
                pg_sys::DATEOID => match rs.get_string_by_name(&tgt_col.name)? {
                    Some(v) => Some(Cell::Date(Date::from_str(&v)?)),
                    None => None,
                },
                pg_sys::TIMESTAMPOID | pg_sys::TIMESTAMPTZOID => {
                    // try convert BigQuery source field FieldType::Timestamp first,
                    // then try convert from FieldType::Datetime
                    match rs.get_f64_by_name(&tgt_col.name) {
                        Ok(val) => val.map(|v| {
                            let ts = pgrx::prelude::to_timestamp(v);
                            Cell::Timestamp(ts.to_utc())
                        }),
                        Err(_) => match rs.get_string_by_name(&tgt_col.name)? {
                            Some(v) => Some(Cell::Timestamp(Timestamp::from_str(&v)?)),
                            None => None,
                        },
                    }
                }
                pg_sys::JSONBOID => rs
                    .get_json_value_by_name(&tgt_col.name)?
                    .map(|v| Cell::Json(JsonB(v))),
                _ => {
                    return Err(BigQueryFdwError::UnsupportedFieldType(tgt_col.name.clone()));
                }
            };
            row.push(&tgt_col.name, cell);
        }

        Ok(true)
    }
}

impl ForeignDataWrapper<BigQueryFdwError> for BigQueryFdw {
    fn new(server: ForeignServer) -> Result<Self, BigQueryFdwError> {
        setup_rustls_default_crypto_provider();

        let mut ret = BigQueryFdw {
            rt: create_interruptible_runtime()?,
            client: None,
            project_id: require_option("project_id", &server.options)?.to_string(),
            dataset_id: require_option("dataset_id", &server.options)?.to_string(),
            table: "".to_string(),
            rowid_col: "".to_string(),
            tgt_cols: Vec::new(),
            job_ref: None,
            page_token: None,
            scan_result: None,
            auth_mock: None,
        };

        // Is authentication mocked
        let mock_auth: bool = server
            .options
            .get("mock_auth")
            .map(|t| t.to_owned())
            .unwrap_or_else(|| "false".to_string())
            == *"true";

        let api_endpoint = server
            .options
            .get("api_endpoint")
            .map(|t| t.to_owned())
            .unwrap_or_else(|| "https://bigquery.googleapis.com/bigquery/v2".to_string());

        let sa_key_json = match mock_auth {
            true => {
                // Key file is not required if we're mocking auth
                let auth_mock = ret.rt.block_on(GoogleAuthMock::start());
                ret.rt.block_on(auth_mock.mock_token(1));
                let auth_mock_uri = auth_mock.uri();
                let dummy_auth_config = dummy_configuration(&auth_mock_uri);
                ret.auth_mock = Some(auth_mock);
                serde_json::to_string_pretty(&dummy_auth_config)
                    .expect("dummy auth config should not fail to serialize")
            }
            false => match server.options.get("sa_key") {
                Some(sa_key) => sa_key.to_owned(),
                None => {
                    let sa_key_id = require_option("sa_key_id", &server.options)?;
                    match get_vault_secret(sa_key_id) {
                        Some(sa_key) => sa_key,
                        None => return Ok(ret),
                    }
                }
            },
        };

        let sa_key = match yup_oauth2::parse_service_account_key(sa_key_json.as_bytes()) {
            Ok(sa_key) => sa_key,
            Err(err) => {
                report_error(
                    PgSqlErrorCode::ERRCODE_FDW_ERROR,
                    format!("parse service account key JSON failed: {err}"),
                );
                return Ok(ret);
            }
        };

        ret.client = match ret.rt.block_on(
            ClientBuilder::new()
                .with_v2_base_url(api_endpoint)
                .build_from_service_account_key(sa_key, false),
        ) {
            Ok(client) => Some(client),
            Err(err) => {
                report_error(
                    PgSqlErrorCode::ERRCODE_FDW_ERROR,
                    format!("create client failed: {err}"),
                );
                None
            }
        };

        stats::inc_stats(Self::FDW_NAME, stats::Metric::CreateTimes, 1);

        Ok(ret)
    }

    fn begin_scan(
        &mut self,
        quals: &[Qual],
        columns: &[Column],
        sorts: &[Sort],
        limit: &Option<Limit>,
        options: &HashMap<String, String>,
    ) -> Result<(), BigQueryFdwError> {
        self.table = require_option("table", options)?.to_string();
        self.tgt_cols = columns.to_vec();

        let sql = self.deparse(quals, columns, sorts, limit);
        self.run_query(sql, options);

        Ok(())
    }

    fn iter_scan(&mut self, row: &mut Row) -> Result<Option<()>, BigQueryFdwError> {
        if let Some(client) = &self.client
            && let Some(ref mut rs) = self.scan_result
        {
            if Self::extract_row(&self.tgt_cols, row, rs)? {
                return Ok(Some(()));
            }

            // no more source data to read
            if self.page_token.is_none() {
                return Ok(None);
            }

            // otherwise, dealing with pagination
            if let Some(job_ref) = &self.job_ref
                && let Some(job_id) = &job_ref.job_id
            {
                match self.rt.block_on(client.job().get_query_results(
                    &self.project_id,
                    job_id,
                    GetQueryResultsParameters {
                        location: job_ref.location.clone(),
                        page_token: self.page_token.clone(),
                        ..Default::default()
                    },
                )) {
                    Ok(resp) => {
                        // replace result set with data from the new page
                        self.job_ref = resp.job_reference.clone();
                        self.page_token = resp.page_token.clone();
                        *rs = ResultSet::new_from_get_query_results_response(resp);
                        if Self::extract_row(&self.tgt_cols, row, rs)? {
                            return Ok(Some(()));
                        }
                    }
                    Err(err) => {
                        self.scan_result = None;
                        report_error(
                            PgSqlErrorCode::ERRCODE_FDW_ERROR,
                            format!("fetch query result failed: {err}"),
                        );
                    }
                }
            }
        }
        Ok(None)
    }

    fn end_scan(&mut self) -> Result<(), BigQueryFdwError> {
        self.scan_result.take();
        Ok(())
    }

    fn begin_modify(&mut self, options: &HashMap<String, String>) -> Result<(), BigQueryFdwError> {
        self.table = require_option("table", options)?.to_string();
        self.rowid_col = require_option("rowid_column", options)?.to_string();

        Ok(())
    }

    fn insert(&mut self, src: &Row) -> Result<(), BigQueryFdwError> {
        if let Some(ref mut client) = self.client {
            let mut insert_request = TableDataInsertAllRequest::new();
            let mut row_json = json!({});

            for (col_name, cell) in src.iter() {
                if let Some(cell) = cell {
                    match cell {
                        Cell::Bool(v) => row_json[col_name] = json!(v),
                        Cell::I8(v) => row_json[col_name] = json!(v),
                        Cell::I16(v) => row_json[col_name] = json!(v),
                        Cell::I32(v) => row_json[col_name] = json!(v),
                        Cell::I64(v) => row_json[col_name] = json!(v),
                        Cell::F32(v) => row_json[col_name] = json!(v),
                        Cell::F64(v) => row_json[col_name] = json!(v),
                        Cell::Numeric(v) => row_json[col_name] = json!(v),
                        Cell::String(v) => row_json[col_name] = json!(v),
                        Cell::Date(v) => row_json[col_name] = json!(v),
                        Cell::Timestamp(v) => row_json[col_name] = json!(v),
                        Cell::Timestamptz(v) => row_json[col_name] = json!(v),
                        Cell::Json(v) => row_json[col_name] = json!(v.0.to_string()),
                        _ => {
                            return Err(BigQueryFdwError::UnsupportedFieldType(
                                col_name.to_owned(),
                            ));
                        }
                    }
                }
            }

            insert_request.add_row(None, row_json)?;

            // execute insert job on BigQuery
            let resp = self.rt.block_on(client.tabledata().insert_all(
                &self.project_id,
                &self.dataset_id,
                &self.table,
                insert_request,
            ))?;
            if let Some(errors) = resp.insert_errors {
                report_error(
                    PgSqlErrorCode::ERRCODE_FDW_ERROR,
                    format!("insert failed: {errors:?}"),
                );
            }
        }

        Ok(())
    }

    fn update(&mut self, rowid: &Cell, new_row: &Row) -> Result<(), BigQueryFdwError> {
        if let Some(ref mut client) = self.client {
            let mut fmt = BigQueryCellFormatter;
            let mut sets = Vec::new();
            for (col, cell) in new_row.iter() {
                if col == &self.rowid_col {
                    continue;
                }
                if let Some(cell) = cell {
                    sets.push(format!("{col} = {}", fmt.fmt_cell(cell)));
                } else {
                    sets.push(format!("{col} = null"));
                }
            }
            let sql = format!(
                "update `{}.{}.{}` set {} where {} = {}",
                self.project_id,
                self.dataset_id,
                self.table,
                sets.join(", "),
                self.rowid_col,
                fmt.fmt_cell(rowid)
            );

            let query_job = client.job().query(&self.project_id, QueryRequest::new(sql));

            // execute update on BigQuery
            if let Err(err) = self.rt.block_on(query_job) {
                report_error(
                    PgSqlErrorCode::ERRCODE_FDW_ERROR,
                    format!("update failed: {err}"),
                );
            }
        }
        Ok(())
    }

    fn delete(&mut self, rowid: &Cell) -> Result<(), BigQueryFdwError> {
        if let Some(ref mut client) = self.client {
            let mut fmt = BigQueryCellFormatter;
            let sql = format!(
                "delete from `{}.{}.{}` where {} = {}",
                self.project_id,
                self.dataset_id,
                self.table,
                self.rowid_col,
                fmt.fmt_cell(rowid)
            );

            let query_job = client.job().query(&self.project_id, QueryRequest::new(sql));

            // execute delete on BigQuery
            if let Err(err) = self.rt.block_on(query_job) {
                report_error(
                    PgSqlErrorCode::ERRCODE_FDW_ERROR,
                    format!("update failed: {err}"),
                );
            }
        }
        Ok(())
    }

    fn supported_aggregates() -> Vec<AggregateKind> {
        vec![
            AggregateKind::Count,
            AggregateKind::CountColumn,
            AggregateKind::Sum,
            AggregateKind::Avg,
            AggregateKind::Min,
            AggregateKind::Max,
        ]
    }

    fn supports_group_by() -> bool {
        true
    }

    fn begin_aggregate_scan(
        &mut self,
        aggregates: &[Aggregate],
        group_by: &[Column],
        quals: &[Qual],
        options: &HashMap<String, String>,
    ) -> Result<(), BigQueryFdwError> {
        self.table = require_option("table", options)?.to_string();

        // tgt_cols must match the SELECT output order: GROUP BY columns first,
        // then aggregate result columns named by their aliases. extract_row
        // looks up each column by name in the BigQuery result, so each alias
        // here must match the AS alias emitted by deparse_aggregate.
        let mut tgt_cols: Vec<Column> = group_by.to_vec();
        for (i, agg) in aggregates.iter().enumerate() {
            tgt_cols.push(Column {
                name: agg.alias.clone(),
                num: group_by.len() + i + 1,
                type_oid: agg.type_oid,
            });
        }
        self.tgt_cols = tgt_cols;

        let sql = self.deparse_aggregate(aggregates, group_by, quals);
        self.run_query(sql, options);

        Ok(())
    }
}

use crate::fdw::bigquery_fdw::{BigQueryFdwError, BigQueryFdwResult};
use auth_mock::GoogleAuthMock;

mod auth_mock {
    use serde::Serialize;
    use std::ops::Deref;
    use wiremock::{
        Mock, MockServer, ResponseTemplate, Times,
        matchers::{method, path},
    };

    pub const AUTH_TOKEN_ENDPOINT: &str = "/:o/oauth2/token";

    pub struct GoogleAuthMock {
        server: MockServer,
    }

    impl Deref for GoogleAuthMock {
        type Target = MockServer;

        fn deref(&self) -> &Self::Target {
            &self.server
        }
    }

    impl GoogleAuthMock {
        pub async fn start() -> Self {
            Self {
                server: MockServer::start().await,
            }
        }
    }

    #[derive(Eq, PartialEq, Serialize, Debug, Clone)]
    pub struct Token {
        access_token: String,
        token_type: String,
        expires_in: u32,
    }

    impl Token {
        fn fake() -> Self {
            Self {
                access_token: "aaaa".to_string(),
                token_type: "bearer".to_string(),
                expires_in: 9999999,
            }
        }
    }

    impl GoogleAuthMock {
        /// Mock token, given how many times the endpoint will be called.
        pub async fn mock_token<T: Into<Times>>(&self, n_times: T) {
            let response = ResponseTemplate::new(200).set_body_json(Token::fake());
            Mock::given(method("POST"))
                .and(path(AUTH_TOKEN_ENDPOINT))
                .respond_with(response)
                .named("mock token")
                .expect(n_times)
                .mount(self)
                .await;
        }
    }
}

pub fn dummy_configuration(oauth_server: &str) -> serde_json::Value {
    let oauth_endpoint = format!("{oauth_server}/:o/oauth2");
    serde_json::json!({
      "type": "service_account",
      "project_id": "dummy",
      "private_key_id": "dummy",
      "private_key": "-----BEGIN PRIVATE KEY-----\nMIIEvwIBADANBgkqhkiG9w0BAQEFAASCBKkwggSlAgEAAoIBAQDNk6cKkWP/4NMu\nWb3s24YHfM639IXzPtTev06PUVVQnyHmT1bZgQ/XB6BvIRaReqAqnQd61PAGtX3e\n8XocTw+u/ZfiPJOf+jrXMkRBpiBh9mbyEIqBy8BC20OmsUc+O/YYh/qRccvRfPI7\n3XMabQ8eFWhI6z/t35oRpvEVFJnSIgyV4JR/L/cjtoKnxaFwjBzEnxPiwtdy4olU\nKO/1maklXexvlO7onC7CNmPAjuEZKzdMLzFszikCDnoKJC8k6+2GZh0/JDMAcAF4\nwxlKNQ89MpHVRXZ566uKZg0MqZqkq5RXPn6u7yvNHwZ0oahHT+8ixPPrAEjuPEKM\nUPzVRz71AgMBAAECggEAfdbVWLW5Befkvam3hea2+5xdmeN3n3elrJhkiXxbAhf3\nE1kbq9bCEHmdrokNnI34vz0SWBFCwIiWfUNJ4UxQKGkZcSZto270V8hwWdNMXUsM\npz6S2nMTxJkdp0s7dhAUS93o9uE2x4x5Z0XecJ2ztFGcXY6Lupu2XvnW93V9109h\nkY3uICLdbovJq7wS/fO/AL97QStfEVRWW2agIXGvoQG5jOwfPh86GZZRYP9b8VNw\ntkAUJe4qpzNbWs9AItXOzL+50/wsFkD/iWMGWFuU8DY5ZwsL434N+uzFlaD13wtZ\n63D+tNAxCSRBfZGQbd7WxJVFfZe/2vgjykKWsdyNAQKBgQDnEBgSI836HGSRk0Ub\nDwiEtdfh2TosV+z6xtyU7j/NwjugTOJEGj1VO/TMlZCEfpkYPLZt3ek2LdNL66n8\nDyxwzTT5Q3D/D0n5yE3mmxy13Qyya6qBYvqqyeWNwyotGM7hNNOix1v9lEMtH5Rd\nUT0gkThvJhtrV663bcAWCALmtQKBgQDjw2rYlMUp2TUIa2/E7904WOnSEG85d+nc\norhzthX8EWmPgw1Bbfo6NzH4HhebTw03j3NjZdW2a8TG/uEmZFWhK4eDvkx+rxAa\n6EwamS6cmQ4+vdep2Ac4QCSaTZj02YjHb06Be3gptvpFaFrotH2jnpXxggdiv8ul\n6x+ooCffQQKBgQCR3ykzGoOI6K/c75prELyR+7MEk/0TzZaAY1cSdq61GXBHLQKT\nd/VMgAN1vN51pu7DzGBnT/dRCvEgNvEjffjSZdqRmrAVdfN/y6LSeQ5RCfJgGXSV\nJoWVmMxhCNrxiX3h01Xgp/c9SYJ3VD54AzeR/dwg32/j/oEAsDraLciXGQKBgQDF\nMNc8k/DvfmJv27R06Ma6liA6AoiJVMxgfXD8nVUDW3/tBCVh1HmkFU1p54PArvxe\nchAQqoYQ3dUMBHeh6ZRJaYp2ATfxJlfnM99P1/eHFOxEXdBt996oUMBf53bZ5cyJ\n/lAVwnQSiZy8otCyUDHGivJ+mXkTgcIq8BoEwERFAQKBgQDmImBaFqoMSVihqHIf\nDa4WZqwM7ODqOx0JnBKrKO8UOc51J5e1vpwP/qRpNhUipoILvIWJzu4efZY7GN5C\nImF9sN3PP6Sy044fkVPyw4SYEisxbvp9tfw8Xmpj/pbmugkB2ut6lz5frmEBoJSN\n3osZlZTgx+pM3sO6ITV6U4ID2Q==\n-----END PRIVATE KEY-----\n",
      "client_email": "dummy@developer.gserviceaccount.com",
      "client_id": "dummy",
      "auth_uri": format!("{}/auth", oauth_endpoint),
      "token_uri": format!("{}{}", oauth_server, auth_mock::AUTH_TOKEN_ENDPOINT),
      "auth_provider_x509_cert_url": format!("{}/v1/certs", oauth_endpoint),
      "client_x509_cert_url": format!("{}/robot/v1/metadata/x509/457015483506-compute%40developer.gserviceaccount.com", oauth_server)
    })
}
