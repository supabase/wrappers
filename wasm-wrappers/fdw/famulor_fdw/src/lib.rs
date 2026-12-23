#[allow(warnings)]
mod bindings;

use serde_json::Value as JsonValue;

use bindings::{
    exports::supabase::wrappers::routines::Guest,
    supabase::wrappers::{
        http, stats, time,
        types::{
            Cell, Column, Context, FdwError, FdwResult, ImportForeignSchemaStmt, ImportSchemaType,
            Options, OptionsType, Row, TypeOid, Value,
        },
        utils,
    },
};

const FDW_NAME: &str = "FamulorFdw";
const DEFAULT_API_URL: &str = "https://app.famulor.io/api/v1";
const DEFAULT_PAGE_SIZE: usize = 100;
const MAX_PAGE_SIZE: usize = 100;

#[derive(Debug, Default)]
struct FamulorFdw {
    base_url: String,
    headers: Vec<(String, String)>,
    page_size: usize,

    // per-scan state
    object: String,
    endpoint: String,
    id_filter: Option<String>,
    filter_qs: String,
    src_rows: Vec<JsonValue>,
    src_idx: usize,
    src_offset: usize,
    has_more: bool,
    remaining: Option<i64>,
}

static mut INSTANCE: *mut FamulorFdw = std::ptr::null_mut::<FamulorFdw>();

impl FamulorFdw {
    fn init_instance() {
        let instance = Self::default();
        unsafe {
            INSTANCE = Box::leak(Box::new(instance));
        }
    }

    fn this_mut() -> &'static mut Self {
        unsafe { &mut (*INSTANCE) }
    }

    // Resolves the Famulor API key from Vault (by name or UUID) or plaintext option.
    fn read_api_key(opts: &Options) -> Result<String, FdwError> {
        if let Some(secret_name) = opts.get("api_key_name") {
            return utils::get_vault_secret_by_name(&secret_name)
                .ok_or_else(|| format!("secret '{secret_name}' not found in Vault"));
        }
        if let Some(secret_id) = opts.get("api_key_id") {
            return utils::get_vault_secret(&secret_id)
                .ok_or_else(|| format!("secret id '{secret_id}' not found in Vault"));
        }
        opts.require("api_key")
    }

    fn extract_pushdowns(&self, ctx: &Context) -> (Option<String>, String) {
        let allowed = pushable_fields(&self.endpoint);
        let supports_id = supports_single_get(&self.endpoint);
        let mut id_filter: Option<String> = None;
        let mut qs = String::new();

        for qual in ctx.get_quals().iter() {
            if qual.use_or() || qual.operator() != "=" {
                continue;
            }
            let Value::Cell(cell) = qual.value() else {
                continue;
            };
            let Some(val) = cell_to_query_value(&cell) else {
                continue;
            };
            let field = qual.field();
            if supports_id && field == "id" {
                id_filter = Some(val);
            } else if allowed.contains(&field.as_str()) {
                qs.push('&');
                qs.push_str(&field);
                qs.push('=');
                qs.push_str(&url_encode(&val));
            }
        }

        (id_filter, qs)
    }

    fn build_request_url(&self) -> String {
        if let Some(ref id) = self.id_filter {
            return format!("{}/{}/{}", self.base_url, self.endpoint, url_encode(id));
        }

        if !is_paginated_endpoint(&self.endpoint) {
            return format!("{}/{}", self.base_url, self.endpoint);
        }

        let limit = match self.remaining {
            Some(rem) if rem > 0 => (rem as usize).min(self.page_size),
            _ => self.page_size,
        };

        format!(
            "{}/{}?limit={}&offset={}{}",
            self.base_url, self.endpoint, limit, self.src_offset, self.filter_qs
        )
    }

    fn fetch_page(&mut self) -> FdwResult {
        self.src_rows.clear();
        self.src_idx = 0;

        let url = self.build_request_url();
        let req = http::Request {
            method: http::Method::Get,
            url,
            headers: self.headers.clone(),
            body: String::default(),
        };

        let resp = http::get(&req)?;

        // Direct ID lookup returning 404 means no matching row rather than a query error.
        if resp.status_code == 404 && self.id_filter.is_some() {
            self.has_more = false;
            return Ok(());
        }

        http::error_for_status(&resp)?;
        stats::inc_stats(FDW_NAME, stats::Metric::BytesIn, resp.body.len() as i64);

        let body: JsonValue = serde_json::from_str(&resp.body)
            .map_err(|e| format!("invalid JSON response from Famulor API: {e}"))?;

        let (rows, has_more) = parse_api_response(
            &body,
            self.src_offset,
            self.id_filter.is_none() && is_paginated_endpoint(&self.endpoint),
        )?;

        self.src_offset += rows.len();
        self.src_rows = rows;
        self.has_more = has_more;

        stats::inc_stats(FDW_NAME, stats::Metric::RowsIn, self.src_rows.len() as i64);

        Ok(())
    }

    fn src_to_cell(&self, src_row: &JsonValue, tgt_col: &Column) -> Result<Option<Cell>, FdwError> {
        let col_name = tgt_col.name();

        if col_name == "attrs" {
            return Ok(Some(Cell::Json(src_row.to_string())));
        }

        let Some(val) = src_row.get(&col_name) else {
            return Ok(None);
        };
        if val.is_null() {
            return Ok(None);
        }

        let cell = match tgt_col.type_oid() {
            TypeOid::Bool => val.as_bool().map(Cell::Bool),
            TypeOid::I8 => val
                .as_i64()
                .and_then(|v| i8::try_from(v).ok())
                .map(Cell::I8),
            TypeOid::I16 => val
                .as_i64()
                .and_then(|v| i16::try_from(v).ok())
                .map(Cell::I16),
            TypeOid::I32 => val
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .map(Cell::I32),
            TypeOid::I64 => val.as_i64().map(Cell::I64),
            TypeOid::F32 => val.as_f64().map(|v| Cell::F32(v as f32)),
            TypeOid::F64 => val.as_f64().map(Cell::F64),
            TypeOid::Numeric => val.as_f64().map(Cell::Numeric),
            TypeOid::String => Some(Cell::String(json_to_string(val))),
            TypeOid::Uuid => val.as_str().map(|s| Cell::Uuid(s.to_owned())),
            TypeOid::Date => {
                if let Some(s) = val.as_str() {
                    let micros = time::parse_from_rfc3339(s)
                        .or_else(|_| time::parse_from_str(s, "%Y-%m-%d"))
                        .map_err(|e| format!("failed to parse date '{s}': {e}"))?;
                    Some(Cell::Date(micros / 1_000_000))
                } else {
                    None
                }
            }
            TypeOid::Timestamp => {
                if let Some(s) = val.as_str() {
                    let ts = time::parse_from_rfc3339(s)
                        .map_err(|e| format!("failed to parse timestamp '{s}': {e}"))?;
                    Some(Cell::Timestamp(ts))
                } else {
                    None
                }
            }
            TypeOid::Timestamptz => {
                if let Some(s) = val.as_str() {
                    let ts = time::parse_from_rfc3339(s)
                        .map_err(|e| format!("failed to parse timestamptz '{s}': {e}"))?;
                    Some(Cell::Timestamptz(ts))
                } else {
                    None
                }
            }
            TypeOid::Json => Some(Cell::Json(val.to_string())),
            _ => {
                return Err(format!("column '{}' has unsupported data type", col_name));
            }
        };

        Ok(cell)
    }
}

fn resolve_endpoint(object: &str) -> Result<&'static str, FdwError> {
    match object {
        "assistants" => Ok("assistants"),
        "calls" => Ok("calls"),
        "campaigns" => Ok("campaigns"),
        "leads" => Ok("leads"),
        "phone_numbers" | "phone-numbers" => Ok("phone-numbers"),
        "knowledge_bases" | "knowledge-bases" => Ok("knowledge-bases"),
        "tools" => Ok("tools"),
        "webhooks" => Ok("webhooks"),
        "scheduled_callbacks" | "scheduled-callbacks" => Ok("scheduled-callbacks"),
        "bookings" => Ok("bookings"),
        "voices" => Ok("voices"),
        "balance" => Ok("balance"),
        "dashboards" => Ok("dashboards"),
        _ => Err(format!(
            "unsupported Famulor object '{object}'; expected one of: assistants, calls, campaigns,              leads, phone_numbers, knowledge_bases, tools, webhooks, scheduled_callbacks,              bookings, voices, balance, dashboards"
        )),
    }
}

fn is_paginated_endpoint(endpoint: &str) -> bool {
    !matches!(endpoint, "balance" | "tools")
}

fn supports_single_get(endpoint: &str) -> bool {
    endpoint != "balance"
}

fn pushable_fields(endpoint: &str) -> &'static [&'static str] {
    match endpoint {
        "calls" => &[
            "assistant_id",
            "status",
            "direction",
            "lead_id",
            "phone_number_id",
        ],
        "campaigns" => &["status"],
        "leads" => &["status", "campaign_id"],
        "bookings" => &["status", "event_type_id", "call_id"],
        "voices" => &["language", "gender", "source"],
        _ => &[],
    }
}

fn cell_to_query_value(cell: &Cell) -> Option<String> {
    match cell {
        Cell::String(s) | Cell::Uuid(s) => Some(s.clone()),
        Cell::Bool(b) => Some(b.to_string()),
        Cell::I8(n) => Some(n.to_string()),
        Cell::I16(n) => Some(n.to_string()),
        Cell::I32(n) => Some(n.to_string()),
        Cell::I64(n) => Some(n.to_string()),
        _ => None,
    }
}

fn json_to_string(val: &JsonValue) -> String {
    match val {
        JsonValue::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn url_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            b => {
                out.push_str(&format!("%{b:02X}"));
            }
        }
    }
    out
}

fn parse_api_response(
    body: &JsonValue,
    current_offset: usize,
    paginated: bool,
) -> Result<(Vec<JsonValue>, bool), FdwError> {
    let data = body.get("data").unwrap_or(body);

    let rows = match data {
        JsonValue::Array(arr) => arr.clone(),
        JsonValue::Object(_) => vec![data.clone()],
        JsonValue::Null => Vec::new(),
        _ => {
            return Err("unexpected 'data' payload type from Famulor API".to_owned());
        }
    };

    if !paginated || rows.is_empty() {
        return Ok((rows, false));
    }

    let has_more = match body
        .get("meta")
        .and_then(|m| m.get("pagination"))
        .and_then(|p| p.get("total"))
        .and_then(JsonValue::as_u64)
    {
        Some(total) => (current_offset + rows.len()) < total as usize,
        None => false,
    };

    Ok((rows, has_more))
}

fn build_import_tables(
    server_name: &str,
    list_type: &ImportSchemaType,
    table_list: &[String],
) -> Vec<String> {
    let defs: &[(&str, &str)] = &[
        (
            "assistants",
            "id text, name text, is_active boolean, mode text, primary_language text,              tts_provider text, tts_voice text, recording_enabled boolean,              max_call_duration_sec integer, outbound_phone_number_id text,              timezone text, created_at timestamp, updated_at timestamp, attrs jsonb",
        ),
        (
            "calls",
            "id text, assistant_id text, phone_number_id text, lead_id text,              direction text, from_number text, to_number text, status text,              duration_sec integer, sentiment text, summary text,              started_at timestamp, answered_at timestamp, ended_at timestamp,              created_at timestamp, updated_at timestamp, attrs jsonb",
        ),
        (
            "campaigns",
            "id text, name text, status text, channel text, assistant_id text,              concurrency integer, retry_max integer, retry_delay_minutes integer,              timezone text, amd_enabled boolean, scheduled_start_at timestamp,              started_at timestamp, completed_at timestamp,              created_at timestamp, updated_at timestamp, attrs jsonb",
        ),
        (
            "leads",
            "id text, campaign_id text, name text, phone text, email text,              source text, status text, display_status text, attempts integer,              last_call_id text, next_attempt_at timestamp,              created_at timestamp, updated_at timestamp, attrs jsonb",
        ),
        (
            "phone_numbers",
            "id text, number text, label text, assistant_id text,              direction_inbound boolean, direction_outbound boolean,              source text, country_iso text, number_type text,              monthly_price_cents integer, status text, sms_capable boolean,              created_at timestamp, updated_at timestamp, attrs jsonb",
        ),
        (
            "knowledge_bases",
            "id text, name text, description text, document_count integer,              created_at timestamp, updated_at timestamp, attrs jsonb",
        ),
        (
            "tools",
            "id text, name text, description text, type text, is_active boolean,              revision integer, usage_count integer,              created_at timestamp, updated_at timestamp, attrs jsonb",
        ),
        (
            "webhooks",
            "id text, name text, url text, is_active boolean,              created_at timestamp, updated_at timestamp, attrs jsonb",
        ),
        (
            "scheduled_callbacks",
            "id text, assistant_id text, phone_number text, status text,              scheduled_at timestamp, created_at timestamp, updated_at timestamp, attrs jsonb",
        ),
        (
            "bookings",
            "id text, event_type_id text, event_type_name text, event_type_slug text,              invitee_name text, invitee_email text, invitee_phone text,              invitee_timezone text, start_at timestamp, end_at timestamp,              status text, source text, call_id text, meeting_url text,              created_at timestamp, attrs jsonb",
        ),
        (
            "voices",
            "id text, name text, language text, gender text, category text,              age text, accent text, preview_url text, source text, attrs jsonb",
        ),
        (
            "balance",
            "minutes_balance integer, credits_balance double precision,              plan_credits_balance integer, available_credits double precision,              currency text, display_currency text, voice_credits_per_min integer,              attrs jsonb",
        ),
        (
            "dashboards",
            "id text, name text, description text,              created_at timestamp, updated_at timestamp, attrs jsonb",
        ),
    ];

    defs.iter()
        .filter(|(name, _)| match list_type {
            ImportSchemaType::All => true,
            ImportSchemaType::LimitTo => table_list.iter().any(|t| t == name),
            ImportSchemaType::Except => !table_list.iter().any(|t| t == name),
        })
        .map(|(name, cols)| {
            let rowid_opt = if *name == "balance" {
                String::new()
            } else {
                ",
                    rowid_column 'id'"
                    .to_owned()
            };
            format!(
                "create foreign table if not exists {name} (
                    {cols}
                )
                server {server_name} options (
                    object '{name}'{rowid_opt}
                )"
            )
        })
        .collect()
}

impl Guest for FamulorFdw {
    fn host_version_requirement() -> String {
        "^0.1.0".to_owned()
    }

    fn init(ctx: &Context) -> FdwResult {
        Self::init_instance();
        let this = Self::this_mut();

        let opts = ctx.get_options(&OptionsType::Server);
        this.base_url = opts
            .require_or("api_url", DEFAULT_API_URL)
            .trim_end_matches('/')
            .to_owned();

        this.page_size = opts
            .require_or("page_size", &DEFAULT_PAGE_SIZE.to_string())
            .parse::<usize>()
            .map_err(|e| format!("invalid page_size: {e}"))?;
        if !(1..=MAX_PAGE_SIZE).contains(&this.page_size) {
            return Err(format!(
                "invalid page_size: must be between 1 and {MAX_PAGE_SIZE}"
            ));
        }

        let api_key = Self::read_api_key(&opts)?;
        this.headers
            .push(("user-agent".to_owned(), "Wrappers Famulor FDW".to_owned()));
        this.headers
            .push(("accept".to_owned(), "application/json".to_owned()));
        this.headers
            .push(("content-type".to_owned(), "application/json".to_owned()));
        this.headers
            .push(("authorization".to_owned(), format!("Bearer {api_key}")));

        stats::inc_stats(FDW_NAME, stats::Metric::CreateTimes, 1);

        Ok(())
    }

    fn begin_scan(ctx: &Context) -> FdwResult {
        let this = Self::this_mut();
        let opts = ctx.get_options(&OptionsType::Table);
        this.object = opts.require("object")?;
        this.endpoint = resolve_endpoint(&this.object)?.to_owned();

        let (id_filter, filter_qs) = this.extract_pushdowns(ctx);
        this.id_filter = id_filter;
        this.filter_qs = filter_qs;
        this.src_offset = 0;
        this.has_more = true;
        this.remaining = ctx
            .get_limit()
            .map(|l| l.offset().saturating_add(l.count()));

        if this.remaining == Some(0) {
            this.src_rows.clear();
            this.src_idx = 0;
            this.has_more = false;
            return Ok(());
        }

        this.fetch_page()
    }

    fn iter_scan(ctx: &Context, row: &Row) -> Result<Option<u32>, FdwError> {
        let this = Self::this_mut();

        if this.remaining == Some(0) {
            return Ok(None);
        }

        if this.src_idx >= this.src_rows.len() {
            if !this.has_more {
                return Ok(None);
            }
            this.fetch_page()?;
            if this.src_rows.is_empty() {
                return Ok(None);
            }
        }

        let src_row = &this.src_rows[this.src_idx];
        for tgt_col in ctx.get_columns() {
            let cell = this.src_to_cell(src_row, &tgt_col)?;
            row.push(cell.as_ref());
        }

        this.src_idx += 1;
        if let Some(ref mut rem) = this.remaining {
            *rem = (*rem - 1).max(0);
        }
        stats::inc_stats(FDW_NAME, stats::Metric::RowsOut, 1);

        Ok(Some(0))
    }

    fn re_scan(_ctx: &Context) -> FdwResult {
        let this = Self::this_mut();
        this.src_offset = 0;
        this.has_more = true;
        if this.remaining == Some(0) {
            this.src_rows.clear();
            this.src_idx = 0;
            this.has_more = false;
            return Ok(());
        }
        this.fetch_page()
    }

    fn end_scan(_ctx: &Context) -> FdwResult {
        let this = Self::this_mut();
        this.src_rows.clear();
        this.src_idx = 0;
        Ok(())
    }

    fn begin_modify(_ctx: &Context) -> FdwResult {
        Err("Famulor FDW is read-only".to_owned())
    }

    fn insert(_ctx: &Context, _row: &Row) -> FdwResult {
        Err("Famulor FDW is read-only".to_owned())
    }

    fn update(_ctx: &Context, _rowid: Cell, _new_row: &Row) -> FdwResult {
        Err("Famulor FDW is read-only".to_owned())
    }

    fn delete(_ctx: &Context, _rowid: Cell) -> FdwResult {
        Err("Famulor FDW is read-only".to_owned())
    }

    fn end_modify(_ctx: &Context) -> FdwResult {
        Err("Famulor FDW is read-only".to_owned())
    }

    fn import_foreign_schema(
        _ctx: &Context,
        stmt: ImportForeignSchemaStmt,
    ) -> Result<Vec<String>, FdwError> {
        Ok(build_import_tables(
            &stmt.server_name,
            &stmt.list_type,
            &stmt.table_list,
        ))
    }
}

bindings::export!(FamulorFdw with_types_in bindings);

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_resolve_endpoint_aliases() {
        assert_eq!(resolve_endpoint("assistants").unwrap(), "assistants");
        assert_eq!(resolve_endpoint("calls").unwrap(), "calls");
        assert_eq!(resolve_endpoint("phone_numbers").unwrap(), "phone-numbers");
        assert_eq!(resolve_endpoint("phone-numbers").unwrap(), "phone-numbers");
        assert_eq!(
            resolve_endpoint("knowledge_bases").unwrap(),
            "knowledge-bases"
        );
        assert_eq!(
            resolve_endpoint("scheduled_callbacks").unwrap(),
            "scheduled-callbacks"
        );
        assert_eq!(resolve_endpoint("balance").unwrap(), "balance");
        assert!(resolve_endpoint("unknown_table").is_err());
    }

    #[test]
    fn test_url_encode() {
        assert_eq!(url_encode("abc-123_456.789~"), "abc-123_456.789~");
        assert_eq!(url_encode("voice:uuid-1"), "voice%3Auuid-1");
        assert_eq!(url_encode("a b&c=d"), "a%20b%26c%3Dd");
    }

    #[test]
    fn test_parse_paginated_response() {
        let page1 = json!({
            "data": [{"id": "c1"}, {"id": "c2"}],
            "meta": {"pagination": {"limit": 2, "offset": 0, "total": 3}}
        });
        let (rows, has_more) = parse_api_response(&page1, 0, true).unwrap();
        assert_eq!(rows.len(), 2);
        assert!(has_more);

        let page2 = json!({
            "data": [{"id": "c3"}],
            "meta": {"pagination": {"limit": 2, "offset": 2, "total": 3}}
        });
        let (rows2, has_more2) = parse_api_response(&page2, 2, true).unwrap();
        assert_eq!(rows2.len(), 1);
        assert!(!has_more2);
    }

    #[test]
    fn test_parse_single_object_balance() {
        let body = json!({
            "data": {
                "minutes_balance": 0,
                "credits_balance": 42.5,
                "currency": "EUR"
            }
        });
        let (rows, has_more) = parse_api_response(&body, 0, false).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(!has_more);
        assert_eq!(rows[0]["currency"], "EUR");
    }

    #[test]
    fn test_parse_unpaginated_tools() {
        let body = json!({
            "data": [{"id": "t1", "name": "lookup"}]
        });
        let (rows, has_more) = parse_api_response(&body, 0, false).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(!has_more);
    }

    #[test]
    fn test_build_import_tables_filtering() {
        let all = build_import_tables("famulor_server", &ImportSchemaType::All, &[]);
        assert_eq!(all.len(), 13);
        assert!(all.iter().any(|ddl| ddl.contains("object 'calls'")));
        assert!(all.iter().any(|ddl| ddl.contains("object 'balance'")));

        let limited = build_import_tables(
            "famulor_server",
            &ImportSchemaType::LimitTo,
            &["calls".to_owned(), "assistants".to_owned()],
        );
        assert_eq!(limited.len(), 2);

        let excepted = build_import_tables(
            "famulor_server",
            &ImportSchemaType::Except,
            &["voices".to_owned()],
        );
        assert_eq!(excepted.len(), 12);
        assert!(!excepted.iter().any(|ddl| ddl.contains("object 'voices'")));
    }

    #[test]
    fn test_pushable_fields() {
        assert!(pushable_fields("calls").contains(&"assistant_id"));
        assert!(pushable_fields("calls").contains(&"status"));
        assert!(pushable_fields("calls").contains(&"direction"));
        assert!(pushable_fields("voices").contains(&"language"));
        assert!(pushable_fields("balance").is_empty());
    }
}
