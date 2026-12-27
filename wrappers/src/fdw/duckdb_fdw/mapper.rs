use arrow_array_compat::{Array, RecordBatch, array::ArrayRef};
use arrow_json_compat::ArrayWriter;
use duckdb::{
    self,
    types::{EnumType, ListType, ValueRef},
};
use pgrx::{
    datum::{
        JsonB, Time, Timestamp, TimestampWithTimeZone, datetime_support::DateTimeConversionError,
    },
    pg_sys,
    prelude::to_timestamp,
    varlena,
};
use regex::Regex;
use serde_json::value::Value as JsonValue;
use std::sync::Arc;
use uuid::Uuid;

use supabase_wrappers::prelude::*;

use super::{DuckdbFdwError, DuckdbFdwResult};

// PostgreSQL's epoch (2000-01-01) in Unix microseconds.
const PG_EPOCH_US: i64 = 946_684_800_000_000;

fn pg_timestamp_micros(unix_micros: i64) -> Result<i64, DateTimeConversionError> {
    unix_micros
        .checked_sub(PG_EPOCH_US)
        .ok_or(DateTimeConversionError::OutOfRange)
}

/// A DuckDB field value read on a worker thread, before it is converted to a
/// wrappers cell on the backend's main thread. Building some cells (numeric,
/// date, timestamp, bytea) calls into Postgres, which is only allowed on the
/// main thread.
pub(super) enum RawCell {
    Bool(bool),
    I8(i8),
    I16(i16),
    F32(f32),
    I32(i32),
    F64(f64),
    I64(i64),
    Numeric(f64),
    String(String),
    /// days since Unix epoch
    Date(i64),
    /// microseconds since midnight
    Time(i64),
    /// microseconds since Unix epoch
    Timestamp(i64),
    /// microseconds since Unix epoch
    Timestamptz(i64),
    Json(JsonValue),
    Bytea(Vec<u8>),
    Uuid(Uuid),
}

fn array_ref_to_json(arr: &ArrayRef) -> DuckdbFdwResult<Option<RawCell>> {
    let batch = RecordBatch::try_from_iter(vec![("dummy", arr.clone())])?;
    let mut buf = Vec::with_capacity(1024);
    let mut writer = ArrayWriter::new(&mut buf);
    writer.write(&batch)?;
    writer.finish()?;
    let json = serde_json::from_slice::<JsonValue>(&buf)?;
    let val = json.pointer("/0/dummy").cloned().unwrap_or_default();
    Ok(Some(RawCell::Json(val)))
}

fn array_to_json(arr: impl Array + Clone + 'static) -> DuckdbFdwResult<Option<RawCell>> {
    let arr: ArrayRef = Arc::new(arr.clone());
    array_ref_to_json(&arr)
}

/// Reads a DuckDB field. Doesn't call into Postgres, so it can run on a
/// worker thread.
pub(super) fn read_cell(
    src_row: &duckdb::Row<'_>,
    col_idx: usize,
    type_oid: pg_sys::Oid,
    col_name: &str,
) -> DuckdbFdwResult<Option<RawCell>> {
    let ret = match type_oid {
        pg_sys::BOOLOID => src_row.get::<_, Option<bool>>(col_idx)?.map(RawCell::Bool),
        pg_sys::CHAROID => src_row.get::<_, Option<i8>>(col_idx)?.map(RawCell::I8),
        pg_sys::INT2OID => src_row.get::<_, Option<i16>>(col_idx)?.map(RawCell::I16),
        pg_sys::FLOAT4OID => src_row.get::<_, Option<f32>>(col_idx)?.map(RawCell::F32),
        pg_sys::INT4OID => src_row.get::<_, Option<i32>>(col_idx)?.map(RawCell::I32),
        pg_sys::FLOAT8OID => src_row.get::<_, Option<f64>>(col_idx)?.map(RawCell::F64),
        pg_sys::INT8OID => src_row.get::<_, Option<i64>>(col_idx)?.map(RawCell::I64),
        pg_sys::NUMERICOID => src_row
            .get::<_, Option<f64>>(col_idx)?
            .map(RawCell::Numeric),
        pg_sys::TEXTOID => src_row
            .get::<_, Option<String>>(col_idx)?
            .map(RawCell::String),
        pg_sys::DATEOID => src_row.get::<_, Option<i64>>(col_idx)?.map(RawCell::Date),
        pg_sys::TIMEOID => src_row.get::<_, Option<i64>>(col_idx)?.map(RawCell::Time),
        pg_sys::TIMESTAMPOID => src_row
            .get::<_, Option<i64>>(col_idx)?
            .map(RawCell::Timestamp),
        pg_sys::TIMESTAMPTZOID => src_row
            .get::<_, Option<i64>>(col_idx)?
            .map(RawCell::Timestamptz),
        pg_sys::JSONBOID => {
            let v = src_row.get_ref::<_>(col_idx)?;
            return match v {
                ValueRef::Null => Ok(None),
                ValueRef::List(arr, _) => match arr {
                    ListType::Regular(arr) => array_to_json(arr.clone()),
                    ListType::Large(arr) => array_to_json(arr.clone()),
                },
                ValueRef::Enum(arr, _) => match arr {
                    EnumType::UInt8(arr) => array_to_json(arr.clone()),
                    EnumType::UInt16(arr) => array_to_json(arr.clone()),
                    EnumType::UInt32(arr) => array_to_json(arr.clone()),
                },
                ValueRef::Struct(arr, _) => array_to_json(arr.clone()),
                ValueRef::Array(arr, _) => array_to_json(arr.clone()),
                ValueRef::Map(arr, _) => array_to_json(arr.clone()),
                ValueRef::Union(arr, _) => array_ref_to_json(arr),
                _ => Err(DuckdbFdwError::UnsupportedColumnType(col_name.to_string())),
            };
        }
        pg_sys::BYTEAOID => src_row
            .get::<_, Option<Vec<u8>>>(col_idx)?
            .map(RawCell::Bytea),
        pg_sys::UUIDOID => match src_row.get::<_, Option<String>>(col_idx)? {
            Some(uuid_str) => Some(RawCell::Uuid(Uuid::parse_str(&uuid_str)?)),
            None => None,
        },
        _ => return Err(DuckdbFdwError::UnsupportedColumnType(col_name.to_string())),
    };
    Ok(ret)
}

/// Converts a DuckDB field to a wrappers cell. Must run on the backend's main
/// thread, as some conversions call into Postgres.
pub(super) fn to_cell(raw: Option<RawCell>) -> DuckdbFdwResult<Option<Cell>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let cell = match raw {
        RawCell::Bool(v) => Cell::Bool(v),
        RawCell::I8(v) => Cell::I8(v),
        RawCell::I16(v) => Cell::I16(v),
        RawCell::F32(v) => Cell::F32(v),
        RawCell::I32(v) => Cell::I32(v),
        RawCell::F64(v) => Cell::F64(v),
        RawCell::I64(v) => Cell::I64(v),
        RawCell::Numeric(v) => Cell::Numeric(pgrx::AnyNumeric::try_from(v)?),
        RawCell::String(v) => Cell::String(v),
        RawCell::Date(v) => {
            let ts = to_timestamp((v * 86_400) as f64);
            Cell::Date(pgrx::prelude::Date::from(ts))
        }
        RawCell::Time(v) => {
            Cell::Time(Time::try_from(v).map_err(|_| DateTimeConversionError::FieldOverflow)?)
        }
        RawCell::Timestamp(v) => Cell::Timestamp(
            Timestamp::try_from(pg_timestamp_micros(v)?)
                .map_err(|_| DateTimeConversionError::OutOfRange)?,
        ),
        RawCell::Timestamptz(v) => Cell::Timestamptz(
            TimestampWithTimeZone::try_from(pg_timestamp_micros(v)?)
                .map_err(|_| DateTimeConversionError::OutOfRange)?,
        ),
        RawCell::Json(v) => Cell::Json(JsonB(v)),
        RawCell::Bytea(v) => Cell::Bytea(varlena::rust_byte_slice_to_bytea(&v).into_pg()),
        RawCell::Uuid(v) => Cell::Uuid(pgrx::Uuid::from_bytes(*v.as_bytes())),
    };
    Ok(Some(cell))
}

pub(super) fn map_column_type(
    tbl_name: &str,
    col_name: &str,
    duckdb_type: &str,
    is_strict: bool,
) -> DuckdbFdwResult<Option<String>> {
    let pg_type = match duckdb_type {
        "BIGINT" | "INT8" | "LONG" => "bigint",
        "BIT" | "VARCHAR" | "CHAR" | "BPCHAR" | "TEXT" | "STRING" => "text",
        "BLOB" | "BYTEA" | "BINARY" | "VARBINARY" => "bytea",
        "BOOLEAN" | "BOOL" | "LOGICAL" => "bool",
        "DATE" => "date",
        "TIME" => "time",
        "TIMESTAMP WITH TIME ZONE" | "TIMESTAMPTZ" => "timestamp with time zone",
        "TIMESTAMP" | "DATETIME" => "TIMESTAMP",
        "DOUBLE" | "FLOAT8" => "double precision",
        "FLOAT" | "FLOAT4" | "REAL" => "real",
        "INTEGER" | "INT4" | "INT" | "SIGNED" => "integer",
        "SMALLINT" | "INT2" | "SHORT" => "smallint",
        "TINYINT" | "INT1" => "\"char\"",
        "UUID" => "uuid",
        s if s.starts_with("DECIMAL") => {
            let re = Regex::new(r"\((?<prec>\d+),(?<scale>\d+)\)").unwrap();
            let (prec, scale) = re
                .captures(s)
                .and_then(|caps| {
                    if let (Ok(prec), Ok(scale)) =
                        (caps["prec"].parse::<u32>(), caps["scale"].parse::<u32>())
                    {
                        Some((prec, scale))
                    } else {
                        None
                    }
                })
                .ok_or_else(|| {
                    DuckdbFdwError::ImportColumnError(col_name.to_owned(), duckdb_type.to_owned())
                })?;
            &format!("numeric({prec}, {scale})")
        }
        s if s.starts_with("JSON")
            || s.ends_with("]")  // for array and list, e.g. VARCHAR[3], INTEGER[]
            || s.starts_with("MAP")
            || s.starts_with("STRUCT")
            || s.starts_with("UNION") =>
        {
            "jsonb"
        }
        _ => {
            if is_strict {
                return Err(DuckdbFdwError::ImportColumnError(
                    format!("{tbl_name}.{col_name}"),
                    duckdb_type.to_string(),
                ));
            }
            ""
        }
    };

    Ok(if pg_type.is_empty() {
        None
    } else {
        Some(pg_type.to_owned())
    })
}
