use crate::stats;
use num_traits::cast::ToPrimitive;
use pgrx::pg_sys;
use pgrx::{PgBuiltInOids, PgOid, prelude::to_timestamp};
use std::collections::HashMap;
use tiberius::{
    Client, Config,
    numeric::Decimal,
    time::chrono::{NaiveDate, NaiveDateTime},
};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncWriteCompatExt;

use supabase_wrappers::prelude::*;

use super::{MssqlFdwError, MssqlFdwResult};

// Map a Postgres expected aggregate result type to a SQL Server type that
// (a) tiberius will read back into the same Rust scalar type that field_to_cell
// expects for that Postgres OID and (b) holds the value without truncation.
// We wrap every aggregate expression in `CAST(... AS <mssql_type>)` so that
// MSSQL's natural result types (int32 for SUM/AVG over int, int32 for COUNT,
// etc.) cannot mismatch what Postgres expects (int8 for SUM(int), numeric
// for SUM(int8), int8 for COUNT, ...).
fn pg_oid_to_mssql_cast(type_oid: pg_sys::Oid) -> Option<&'static str> {
    match PgOid::from(type_oid) {
        PgOid::BuiltIn(PgBuiltInOids::INT8OID) => Some("bigint"),
        PgOid::BuiltIn(PgBuiltInOids::INT4OID) => Some("int"),
        PgOid::BuiltIn(PgBuiltInOids::INT2OID) => Some("smallint"),
        PgOid::BuiltIn(PgBuiltInOids::FLOAT4OID) => Some("real"),
        PgOid::BuiltIn(PgBuiltInOids::FLOAT8OID) => Some("float"),
        PgOid::BuiltIn(PgBuiltInOids::NUMERICOID) => Some("numeric(38,10)"),
        PgOid::BuiltIn(PgBuiltInOids::DATEOID) => Some("date"),
        PgOid::BuiltIn(PgBuiltInOids::TIMESTAMPOID) => Some("datetime2"),
        _ => None,
    }
}

// convert a source field to a wrappers cell
fn field_to_cell(src_row: &tiberius::Row, tgt_col: &Column) -> MssqlFdwResult<Option<Cell>> {
    let col_name = tgt_col.name.as_str();

    let ret = match PgOid::from(tgt_col.type_oid) {
        PgOid::BuiltIn(PgBuiltInOids::BOOLOID) => {
            src_row.try_get::<bool, &str>(col_name)?.map(Cell::Bool)
        }
        PgOid::BuiltIn(PgBuiltInOids::CHAROID) => match src_row.try_get::<u8, &str>(col_name)? {
            Some(value) => {
                let value: i8 = value.try_into()?;
                Some(Cell::I8(value))
            }
            None => None,
        },
        PgOid::BuiltIn(PgBuiltInOids::INT2OID) => {
            src_row.try_get::<i16, &str>(col_name)?.map(Cell::I16)
        }
        PgOid::BuiltIn(PgBuiltInOids::FLOAT4OID) => {
            src_row.try_get::<f32, &str>(col_name)?.map(Cell::F32)
        }
        PgOid::BuiltIn(PgBuiltInOids::INT4OID) => {
            src_row.try_get::<i32, &str>(col_name)?.map(Cell::I32)
        }
        PgOid::BuiltIn(PgBuiltInOids::FLOAT8OID) => {
            src_row.try_get::<f64, &str>(col_name)?.map(Cell::F64)
        }
        PgOid::BuiltIn(PgBuiltInOids::INT8OID) => {
            src_row.try_get::<i64, &str>(col_name)?.map(Cell::I64)
        }
        PgOid::BuiltIn(PgBuiltInOids::NUMERICOID) => src_row
            .try_get::<Decimal, &str>(col_name)?
            .and_then(|v| v.to_f64())
            .map(pgrx::AnyNumeric::try_from)
            .transpose()?
            .map(Cell::Numeric),
        PgOid::BuiltIn(PgBuiltInOids::TEXTOID) => src_row
            .try_get::<&str, &str>(col_name)?
            .map(|v| Cell::String(v.to_owned())),
        PgOid::BuiltIn(PgBuiltInOids::DATEOID) => {
            src_row.try_get::<NaiveDate, &str>(col_name)?.map(|v| {
                let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
                let seconds_from_epoch = v.signed_duration_since(epoch).num_seconds();
                let ts = to_timestamp(seconds_from_epoch as f64);
                Cell::Date(pgrx::prelude::Date::from(ts))
            })
        }
        PgOid::BuiltIn(PgBuiltInOids::TIMESTAMPOID) => {
            src_row.try_get::<NaiveDateTime, &str>(col_name)?.map(|v| {
                let ts = to_timestamp(v.and_utc().timestamp() as f64);
                Cell::Timestamp(ts.to_utc())
            })
        }
        PgOid::BuiltIn(PgBuiltInOids::TIMESTAMPTZOID) => {
            src_row.try_get::<NaiveDateTime, &str>(col_name)?.map(|v| {
                let ts = to_timestamp(v.and_utc().timestamp() as f64);
                Cell::Timestamptz(ts)
            })
        }
        _ => {
            return Err(MssqlFdwError::UnsupportedColumnType(tgt_col.name.clone()));
        }
    };

    Ok(ret)
}

pub(crate) struct MssqlCellFormatter;

impl CellFormatter for MssqlCellFormatter {
    fn sanitize(&self, s: &str) -> String {
        s.replace('\'', "''")
    }
    fn fmt_cell(&mut self, cell: &Cell) -> String {
        match cell {
            // format boolean type to 0 or 1
            Cell::Bool(v) => format!("{}", *v as u8),
            Cell::String(v) => format!("'{}'", self.sanitize(v)),
            Cell::Json(v) => format!("'{}'", self.sanitize(&v.0.to_string())),
            Cell::StringArray(v) => {
                let res = v
                    .iter()
                    .map(|e| match e {
                        Some(val) => format!("'{}'", self.sanitize(val)),
                        None => "null".to_owned(),
                    })
                    .collect::<Vec<String>>()
                    .join(",");
                format!("({res})")
            }
            _ => format!("{cell}"),
        }
    }
}

#[wrappers_fdw(
    version = "0.1.4",
    author = "Supabase",
    website = "https://github.com/supabase/wrappers/tree/main/wrappers/src/fdw/mssql_fdw",
    error_type = "MssqlFdwError"
)]
pub(crate) struct MssqlFdw {
    rt: supabase_wrappers::runtime::Runtime,
    config: Config,
    table: String,
    tgt_cols: Vec<Column>,
    scan_result: Vec<tiberius::Row>,
    iter_idx: usize,
}

impl MssqlFdw {
    const FDW_NAME: &'static str = "MssqlFdw";

    fn deparse(
        &self,
        quals: &[Qual],
        columns: &[Column],
        sorts: &[Sort],
        limit: &Option<Limit>,
    ) -> MssqlFdwResult<String> {
        let tgts = if columns.is_empty() {
            "*".to_string()
        } else {
            columns
                .iter()
                .map(|c| c.name.clone())
                .collect::<Vec<String>>()
                .join(", ")
        };

        let mut sql = format!("select {} from {} as _wrappers_tbl", tgts, self.table);

        if !quals.is_empty() {
            let cond = quals
                .iter()
                .map(|q| {
                    let oper = q.operator.as_str();
                    let mut fmt = MssqlCellFormatter;
                    if let Value::Cell(cell) = &q.value {
                        // deparse boolean test qual, e.g. "bool_col is true" => "bool_col = 1"
                        if let Cell::Bool(_) = cell {
                            if oper == "is" {
                                return format!("{} = {}", q.field, fmt.fmt_cell(cell));
                            } else if oper == "is not" {
                                return format!("{} <> {}", q.field, fmt.fmt_cell(cell));
                            }
                        }
                    }
                    q.deparse_with_fmt(&mut fmt)
                })
                .collect::<Vec<String>>()
                .join(" and ");

            if !cond.is_empty() {
                sql.push_str(&format!(" where {cond}"));
            }
        }

        // push down sorts
        if !sorts.is_empty() {
            let order_by = sorts
                .iter()
                .map(|sort| {
                    let mut clause = sort.field.to_string();
                    if sort.reversed {
                        clause.push_str(" desc");
                    } else {
                        clause.push_str(" asc");
                    }
                    clause
                })
                .collect::<Vec<String>>()
                .join(", ");
            sql.push_str(&format!(" order by {order_by}"));
        }

        // push down limits
        // Note: Postgres will take limit and offset locally after reading rows
        // from remote, so we calculate the real limit and only use it without
        // pushing down offset.
        if let Some(limit) = limit {
            if sorts.is_empty() {
                return Err(MssqlFdwError::SyntaxError(
                    "'limit' must be with 'order by' clause".to_string(),
                ));
            }

            let real_limit = limit.offset + limit.count;
            sql.push_str(&format!(" offset 0 rows fetch next {real_limit} rows only",));
        }

        Ok(sql)
    }

    fn deparse_aggregate(
        &self,
        aggregates: &[Aggregate],
        group_by: &[Column],
        quals: &[Qual],
    ) -> MssqlFdwResult<String> {
        // SELECT: group-by columns first, then aggregate expressions with
        // aliases. Each aggregate is wrapped in CAST(... AS <mssql_type>) so
        // the value returned from MSSQL is read back into the exact Rust
        // scalar type field_to_cell uses for the Postgres aggregate result
        // type. COUNT is mapped to COUNT_BIG so the result fits Postgres'
        // int8 expectation without overflow.
        let mut select_items: Vec<String> = group_by.iter().map(|c| c.name.clone()).collect();
        for agg in aggregates {
            let inner = match agg.kind {
                AggregateKind::Count => "count_big(*)".to_string(),
                AggregateKind::CountColumn => {
                    let col = agg.column.as_ref().map(|c| c.name.as_str()).unwrap_or("*");
                    if agg.distinct {
                        format!("count_big(distinct {col})")
                    } else {
                        format!("count_big({col})")
                    }
                }
                _ => {
                    let col = agg.column.as_ref().map(|c| c.name.as_str()).unwrap_or("*");
                    format!("{}({})", agg.kind.sql_name().to_lowercase(), col)
                }
            };
            let cast_type = pg_oid_to_mssql_cast(agg.type_oid).ok_or_else(|| {
                MssqlFdwError::SyntaxError(format!(
                    "aggregate result type oid {} is not supported for pushdown",
                    agg.type_oid.to_u32()
                ))
            })?;
            select_items.push(format!("cast({inner} as {cast_type}) as {}", agg.alias));
        }

        let mut sql = format!(
            "select {} from {} as _wrappers_tbl",
            select_items.join(", "),
            self.table
        );

        // WHERE — same boolean-test handling as deparse()
        if !quals.is_empty() {
            let cond = quals
                .iter()
                .map(|q| {
                    let oper = q.operator.as_str();
                    let mut fmt = MssqlCellFormatter;
                    if let Value::Cell(cell) = &q.value
                        && let Cell::Bool(_) = cell
                    {
                        if oper == "is" {
                            return format!("{} = {}", q.field, fmt.fmt_cell(cell));
                        } else if oper == "is not" {
                            return format!("{} <> {}", q.field, fmt.fmt_cell(cell));
                        }
                    }
                    q.deparse_with_fmt(&mut fmt)
                })
                .collect::<Vec<String>>()
                .join(" and ");
            if !cond.is_empty() {
                sql.push_str(&format!(" where {cond}"));
            }
        }

        // GROUP BY
        if !group_by.is_empty() {
            let cols = group_by
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            sql.push_str(&format!(" group by {cols}"));
        }

        Ok(sql)
    }
}

impl ForeignDataWrapper<MssqlFdwError> for MssqlFdw {
    fn new(server: ForeignServer) -> MssqlFdwResult<Self> {
        let rt = create_interruptible_runtime()?;
        let conn_str = match server.options.get("conn_string") {
            Some(conn_str) => conn_str.to_owned(),
            None => {
                let conn_str_id = require_option("conn_string_id", &server.options)?;
                get_vault_secret(conn_str_id).unwrap_or_default()
            }
        };
        let config = Config::from_ado_string(&conn_str)?;

        stats::inc_stats(Self::FDW_NAME, stats::Metric::CreateTimes, 1);

        Ok(MssqlFdw {
            rt,
            config,
            table: String::default(),
            tgt_cols: Vec::new(),
            scan_result: Vec::new(),
            iter_idx: 0,
        })
    }

    fn begin_scan(
        &mut self,
        quals: &[Qual],
        columns: &[Column],
        sorts: &[Sort],
        limit: &Option<Limit>,
        options: &HashMap<String, String>,
    ) -> MssqlFdwResult<()> {
        self.table = require_option("table", options)?.to_string();
        self.tgt_cols = columns.to_vec();

        self.iter_idx = 0;

        // create sql server client
        let tcp = self
            .rt
            .block_on(TcpStream::connect(self.config.get_addr()))?;
        tcp.set_nodelay(true)?;
        let mut client = self
            .rt
            .block_on(Client::connect(self.config.clone(), tcp.compat_write()))?;

        // compile sql query to run on remote
        let sql = self.deparse(quals, columns, sorts, limit)?;

        // run query on remote sql server and store full result set locally
        self.scan_result = self.rt.block_on(
            self.rt
                .block_on(client.simple_query(sql))?
                .into_first_result(),
        )?;

        stats::inc_stats(
            Self::FDW_NAME,
            stats::Metric::RowsIn,
            self.scan_result.len() as i64,
        );
        stats::inc_stats(
            Self::FDW_NAME,
            stats::Metric::RowsOut,
            self.scan_result.len() as i64,
        );

        Ok(())
    }

    fn iter_scan(&mut self, row: &mut Row) -> MssqlFdwResult<Option<()>> {
        if self.iter_idx >= self.scan_result.len() {
            return Ok(None);
        }

        let src_row = &self.scan_result[self.iter_idx];
        let mut tgt_row = Row::new();

        for tgt_col in &self.tgt_cols {
            let cell = field_to_cell(src_row, tgt_col)?;
            tgt_row.push(&tgt_col.name, cell);
        }

        row.replace_with(tgt_row);
        self.iter_idx += 1;

        Ok(Some(()))
    }

    fn re_scan(&mut self) -> MssqlFdwResult<()> {
        self.iter_idx = 0;
        Ok(())
    }

    fn end_scan(&mut self) -> MssqlFdwResult<()> {
        self.scan_result.clear();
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
    ) -> MssqlFdwResult<()> {
        self.table = require_option("table", options)?.to_string();
        self.iter_idx = 0;

        // tgt_cols must match the SELECT output order: group-by columns first,
        // then aggregate result columns named by their aliases. field_to_cell
        // looks up each column by name in the tiberius row, so the alias here
        // must match the AS alias emitted by deparse_aggregate.
        let mut tgt_cols: Vec<Column> = group_by.to_vec();
        for (i, agg) in aggregates.iter().enumerate() {
            tgt_cols.push(Column {
                name: agg.alias.clone(),
                num: group_by.len() + i + 1,
                type_oid: agg.type_oid,
            });
        }
        self.tgt_cols = tgt_cols;

        // create sql server client
        let tcp = self
            .rt
            .block_on(TcpStream::connect(self.config.get_addr()))?;
        tcp.set_nodelay(true)?;
        let mut client = self
            .rt
            .block_on(Client::connect(self.config.clone(), tcp.compat_write()))?;

        let sql = self.deparse_aggregate(aggregates, group_by, quals)?;

        self.scan_result = self.rt.block_on(
            self.rt
                .block_on(client.simple_query(sql))?
                .into_first_result(),
        )?;

        stats::inc_stats(
            Self::FDW_NAME,
            stats::Metric::RowsIn,
            self.scan_result.len() as i64,
        );
        stats::inc_stats(
            Self::FDW_NAME,
            stats::Metric::RowsOut,
            self.scan_result.len() as i64,
        );

        Ok(())
    }
}
