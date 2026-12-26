use crate::stats;
use arrow_array::{Array, RecordBatch, array};
use aws_sdk_s3 as s3;
use chrono::NaiveDate;
use futures::TryStreamExt;
use parquet::arrow::ProjectionMask;
use parquet::arrow::async_reader::{
    AsyncFileReader, ParquetRecordBatchStream, ParquetRecordBatchStreamBuilder,
};
use pgrx::datum::datetime_support::to_timestamp;
use pgrx::pg_sys;
use pgrx::prelude::Date;
use std::cmp::min;
use std::future::Future;
use std::io::{Cursor, Error as IoError, Result as IoResult, SeekFrom};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncSeek, ReadBuf};

use supabase_wrappers::prelude::*;

use super::{S3FdwError, S3FdwResult};

// convert an error to IO error
#[inline]
fn to_io_error(err: impl std::error::Error) -> IoError {
    IoError::other(err.to_string())
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

// object size and a chunk of its bytes
type ObjectChunk = IoResult<(u64, Vec<u8>)>;

// get the size of an S3 object
async fn fetch_object_size(client: s3::Client, bucket: String, object: String) -> IoResult<u64> {
    let output = client
        .get_object_attributes()
        .bucket(&bucket)
        .key(&object)
        .object_attributes(s3::types::ObjectAttributes::ObjectSize)
        .send()
        .await
        .map_err(to_io_error)?;
    output
        .object_size()
        .map(|size| size as u64)
        .ok_or_else(|| IoError::other("object has no size attribute"))
}

// get a byte range of an S3 object
async fn fetch_range(
    client: s3::Client,
    bucket: String,
    object: String,
    start: u64,
    len: u64,
) -> IoResult<Vec<u8>> {
    let range = format!(
        "bytes={}-{}",
        start,
        start.saturating_add(len).saturating_sub(1)
    );
    let output = client
        .get_object()
        .bucket(&bucket)
        .key(&object)
        .range(range)
        .send()
        .await
        .map_err(to_io_error)?;
    let data = output.body.collect().await.map_err(to_io_error)?;
    Ok(data.into_bytes().to_vec())
}

// async reader for a single S3 parquet file
//
// All the requests are made by futures which are driven by the caller, so
// waiting for the remote side never blocks inside `poll_read()` and the
// caller can stop waiting at any time.
pub(super) struct S3ParquetReader {
    client: s3::Client,
    bucket: String,
    object: String,
    object_size: Option<u64>,

    // position of the next byte handed out to the reader
    pos: u64,

    // fetched bytes which are not handed out yet, they start at `pos`
    chunk: Vec<u8>,
    chunk_off: usize,

    // request in flight to get more bytes, resolves to object size and bytes
    fetch: Option<BoxFuture<ObjectChunk>>,

    // seek from the end of object waiting for object size to be known
    seek_from_end: Option<i64>,
    size_fetch: Option<BoxFuture<IoResult<u64>>>,
}

impl S3ParquetReader {
    fn new(client: &s3::Client, bucket: &str, object: &str) -> Self {
        S3ParquetReader {
            client: client.clone(),
            bucket: bucket.to_owned(),
            object: object.to_owned(),
            object_size: None,
            pos: 0,
            chunk: Vec::new(),
            chunk_off: 0,
            fetch: None,
            seek_from_end: None,
            size_fetch: None,
        }
    }

    // forget everything fetched, used when the position changes
    fn discard_fetched(&mut self) {
        self.chunk.clear();
        self.chunk_off = 0;
        self.fetch = None;
    }
}

impl AsyncRead for S3ParquetReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<IoResult<()>> {
        let this = &mut *self;

        // fetch more bytes if there is nothing left from previous request
        if this.chunk_off >= this.chunk.len() {
            if this.fetch.is_none() {
                let (client, bucket, object) = (
                    this.client.clone(),
                    this.bucket.clone(),
                    this.object.clone(),
                );
                let (known_size, start, want) =
                    (this.object_size, this.pos, buf.remaining() as u64);
                this.fetch = Some(Box::pin(async move {
                    let size = match known_size {
                        Some(size) => size,
                        None => {
                            fetch_object_size(client.clone(), bucket.clone(), object.clone())
                                .await?
                        }
                    };
                    let len = min(want, size.saturating_sub(start));
                    if len == 0 {
                        return Ok((size, Vec::new()));
                    }
                    let data = fetch_range(client, bucket, object, start, len).await?;
                    Ok((size, data))
                }));
            }

            let Some(fetch) = this.fetch.as_mut() else {
                return Poll::Ready(Err(IoError::other("no request in flight")));
            };
            let (size, data) = match fetch.as_mut().poll(cx) {
                Poll::Ready(Ok(result)) => result,
                Poll::Ready(Err(err)) => {
                    this.fetch = None;
                    return Poll::Ready(Err(err));
                }
                Poll::Pending => return Poll::Pending,
            };
            this.fetch = None;
            this.object_size = Some(size);
            this.chunk = data;
            this.chunk_off = 0;
        }

        // hand out fetched bytes, nothing to hand out means end of file
        let len = min(buf.remaining(), this.chunk.len() - this.chunk_off);
        buf.put_slice(&this.chunk[this.chunk_off..this.chunk_off + len]);
        this.chunk_off += len;
        this.pos = this.pos.saturating_add(len as u64);
        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for S3ParquetReader {
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> IoResult<()> {
        self.discard_fetched();
        self.seek_from_end = None;
        match position {
            SeekFrom::Start(pos) => {
                self.pos = pos;
            }
            SeekFrom::End(pos) => match self.object_size {
                Some(object_size) => self.pos = (object_size as i64 + pos) as u64,
                // object size is fetched in `poll_complete()`
                None => self.seek_from_end = Some(pos),
            },
            SeekFrom::Current(pos) => {
                // the position moves from where the reader is, which is
                // `pos` as bytes not handed out were discarded above
                self.pos = (self.pos as i64 + pos) as u64;
            }
        }

        Ok(())
    }

    fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<IoResult<u64>> {
        let this = &mut *self;
        if let Some(offset) = this.seek_from_end {
            if this.size_fetch.is_none() {
                this.size_fetch = Some(Box::pin(fetch_object_size(
                    this.client.clone(),
                    this.bucket.clone(),
                    this.object.clone(),
                )));
            }
            let Some(size_fetch) = this.size_fetch.as_mut() else {
                return Poll::Ready(Err(IoError::other("no request in flight")));
            };
            let size = match size_fetch.as_mut().poll(cx) {
                Poll::Ready(result) => {
                    this.size_fetch = None;
                    result?
                }
                Poll::Pending => return Poll::Pending,
            };
            this.object_size = Some(size);
            this.pos = (size as i64 + offset) as u64;
            this.seek_from_end = None;
        }
        Poll::Ready(Ok(this.pos))
    }
}

// S3 parquet file read manager
#[derive(Default)]
pub(super) struct S3Parquet {
    // parquet record batch stream reader
    stream: Option<ParquetRecordBatchStream<Box<dyn AsyncFileReader>>>,

    // a record batch
    batch: Option<RecordBatch>,
    batch_idx: usize,
}

impl S3Parquet {
    const FDW_NAME: &'static str = "S3Fdw";

    // open batch stream from local buffer
    pub(super) async fn open_local_stream(&mut self, buf: Vec<u8>) -> S3FdwResult<()> {
        let cursor: Box<dyn AsyncFileReader> = Box::new(Cursor::new(buf));
        let builder = ParquetRecordBatchStreamBuilder::new(cursor).await?;
        let stream = builder.build()?;
        self.stream = Some(stream);
        Ok(())
    }

    // open async record batch stream
    pub(super) async fn open_async_stream(
        &mut self,
        client: &s3::Client,
        bucket: &str,
        object: &str,
        tgt_cols: &[Column],
    ) -> S3FdwResult<()> {
        let rdr: Box<dyn AsyncFileReader> = Box::new(S3ParquetReader::new(client, bucket, object));
        let builder = ParquetRecordBatchStreamBuilder::new(rdr).await?;

        // get parquet file metadata
        let file_metadata = builder.metadata().file_metadata();
        let schema = file_metadata.schema_descr();
        let cols = schema.columns();

        // find target column indexes in parquest columns
        let project_indexes = tgt_cols
            .iter()
            .map(|tgt_col| {
                cols.iter()
                    .position(|col| col.name() == tgt_col.name)
                    .unwrap_or_else(|| {
                        panic!("column '{}' not found in parquet file", tgt_col.name)
                    })
            })
            .collect::<Vec<usize>>();

        // set up projections for the builder
        let mask = ProjectionMask::roots(schema, project_indexes);
        let stream = builder.with_projection(mask).build()?;

        self.stream = Some(stream);
        self.batch = None;
        self.batch_idx = 0;

        Ok(())
    }

    // refill record batch
    pub(super) async fn refill(&mut self) -> S3FdwResult<Option<()>> {
        // if there are still records in the batch
        if let Some(batch) = &self.batch
            && self.batch_idx < batch.num_rows()
        {
            return Ok(Some(()));
        }

        // otherwise, read one moe batch
        if let Some(stream) = &mut self.stream {
            let result = stream.try_next().await?;
            return Ok(result.map(|batch| {
                stats::inc_stats(
                    Self::FDW_NAME,
                    stats::Metric::RowsIn,
                    batch.num_rows() as i64,
                );
                stats::inc_stats(
                    Self::FDW_NAME,
                    stats::Metric::BytesIn,
                    batch.get_array_memory_size() as i64,
                );

                self.batch = Some(batch);
                self.batch_idx = 0;
            }));
        }

        Ok(None)
    }

    // read one row from record batch
    pub(super) fn read_into_row(
        &mut self,
        row: &mut Row,
        tgt_cols: &Vec<Column>,
    ) -> S3FdwResult<Option<()>> {
        if let Some(batch) = &self.batch {
            for tgt_col in tgt_cols {
                let col = batch
                    .column_by_name(&tgt_col.name)
                    .ok_or(S3FdwError::ColumnNotFound(tgt_col.name.clone()))?;

                macro_rules! col_to_cell {
                    ($array_type:ident, $cell_type:ident) => {{
                        let arr = col
                            .as_any()
                            .downcast_ref::<array::$array_type>()
                            .ok_or(S3FdwError::ColumnTypeNotMatch(tgt_col.name.clone()))?;
                        if arr.is_null(self.batch_idx) {
                            None
                        } else {
                            Some(Cell::$cell_type(arr.value(self.batch_idx)))
                        }
                    }};
                }

                let cell = match tgt_col.type_oid {
                    pg_sys::BOOLOID => col_to_cell!(BooleanArray, Bool),
                    pg_sys::CHAROID => col_to_cell!(Int8Array, I8),
                    pg_sys::INT2OID => col_to_cell!(Int16Array, I16),
                    pg_sys::FLOAT4OID => col_to_cell!(Float32Array, F32),
                    pg_sys::INT4OID => col_to_cell!(Int32Array, I32),
                    pg_sys::FLOAT8OID => col_to_cell!(Float64Array, F64),
                    pg_sys::INT8OID => col_to_cell!(Int64Array, I64),
                    pg_sys::NUMERICOID => {
                        let arr = col
                            .as_any()
                            .downcast_ref::<array::Float64Array>()
                            .ok_or(S3FdwError::ColumnTypeNotMatch(tgt_col.name.clone()))?;
                        if arr.is_null(self.batch_idx) {
                            None
                        } else {
                            let value = arr.value(self.batch_idx);
                            let num = pgrx::AnyNumeric::try_from(value)?;
                            Some(Cell::Numeric(num))
                        }
                    }
                    pg_sys::TEXTOID => {
                        // 'text' type can be converted from StringArray, StringViewArray and
                        // generic BinaryArray
                        if col.is_null(self.batch_idx) {
                            None
                        } else if let Some(arr) = col.as_any().downcast_ref::<array::StringArray>()
                        {
                            Some(Cell::String(arr.value(self.batch_idx).to_string()))
                        } else if let Some(arr) =
                            col.as_any().downcast_ref::<array::StringViewArray>()
                        {
                            Some(Cell::String(arr.value(self.batch_idx).to_string()))
                        } else if let Some(arr) = col.as_any().downcast_ref::<array::BinaryArray>()
                        {
                            let s = String::from_utf8_lossy(arr.value(self.batch_idx));
                            Some(Cell::String(s.to_string()))
                        } else {
                            return Err(S3FdwError::ColumnTypeNotMatch(tgt_col.name.clone()));
                        }
                    }
                    pg_sys::DATEOID => {
                        let arr = col
                            .as_any()
                            .downcast_ref::<array::Date64Array>()
                            .ok_or(S3FdwError::ColumnTypeNotMatch(tgt_col.name.clone()))?;
                        if arr.is_null(self.batch_idx) {
                            None
                        } else {
                            arr.value_as_date(self.batch_idx).map(|dt| {
                                let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)
                                    .expect("1/1/1970 is a valid NaiveDate");
                                let seconds_from_epoch =
                                    dt.signed_duration_since(epoch).num_seconds();
                                let ts = to_timestamp(seconds_from_epoch as f64);
                                Cell::Date(Date::from(ts))
                            })
                        }
                    }
                    pg_sys::TIMESTAMPOID => {
                        let arr = col
                            .as_any()
                            .downcast_ref::<array::TimestampNanosecondArray>()
                            .ok_or(S3FdwError::ColumnTypeNotMatch(tgt_col.name.clone()))?;
                        if arr.is_null(self.batch_idx) {
                            None
                        } else {
                            arr.value_as_datetime(self.batch_idx).map(|ts| {
                                let ts = to_timestamp(ts.and_utc().timestamp() as f64);
                                Cell::Timestamp(ts.to_utc())
                            })
                        }
                    }
                    pg_sys::TIMESTAMPTZOID => {
                        let arr = col
                            .as_any()
                            .downcast_ref::<array::TimestampNanosecondArray>()
                            .ok_or(S3FdwError::ColumnTypeNotMatch(tgt_col.name.clone()))?;
                        if arr.is_null(self.batch_idx) {
                            None
                        } else {
                            arr.value_as_datetime(self.batch_idx).map(|ts| {
                                let ts = to_timestamp(ts.and_utc().timestamp() as f64);
                                Cell::Timestamptz(ts)
                            })
                        }
                    }
                    _ => return Err(S3FdwError::UnsupportedColumnType(tgt_col.name.clone())),
                };
                row.push(&tgt_col.name, cell);
            }
            self.batch_idx += 1;
            return Ok(Some(()));
        }
        Ok(None)
    }
}
