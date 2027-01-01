//! CSV parts: the header check and the decode of one file into batches.
//!
//! The bytes stream from the store into the CSV decoder of Arrow, which
//! splits records and yields every field as text (an empty field is NULL);
//! each declared column is then converted by its strict parser
//! ([`crate::types::CsvType::convert`]). The decoder holds at most one
//! batch of records, and the rows per batch follow the average record size
//! of the previous batch, so a batch stays near the byte limit.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_csv::reader::{Decoder, ReaderBuilder};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use futures_util::stream::{BoxStream, StreamExt};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::plan::rows_per_batch;
use crate::types::{CsvType, PlannedColumn};

/// Rows of the first batch of a file, before its record size is known.
const FIRST_BATCH_ROWS: usize = 1024;

/// How a dataset's CSV files are written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CsvOptions {
    /// Field delimiter.
    pub delimiter: u8,
    /// Quote character.
    pub quote: u8,
    /// Escape character inside quotes, when the files use one instead of
    /// doubled quotes.
    pub escape: Option<u8>,
    /// Whether the first record of every file names the columns. Without a
    /// header, `columns` names every column in file order.
    pub header: bool,
    /// Declared types by column name; undeclared columns are `utf8`.
    pub columns: Vec<(String, CsvType)>,
}

impl Default for CsvOptions {
    fn default() -> Self {
        Self {
            delimiter: b',',
            quote: b'"',
            escape: None,
            header: true,
            columns: Vec::new(),
        }
    }
}

impl CsvOptions {
    fn builder(&self, schema: SchemaRef) -> ReaderBuilder {
        let b = ReaderBuilder::new(schema)
            .with_header(false)
            .with_delimiter(self.delimiter)
            .with_quote(self.quote);
        match self.escape {
            Some(e) => b.with_escape(e),
            None => b,
        }
    }

    /// The planned columns of a file with these `names` (the header, or the
    /// declared names without one).
    ///
    /// # Errors
    ///
    /// `InvalidRequest` for a declared column the file does not have.
    pub fn plan_columns(&self, names: &[String]) -> Result<Vec<PlannedColumn>> {
        if let Some((missing, _)) = self.columns.iter().find(|(n, _)| !names.contains(n)) {
            return Err(Error::InvalidRequest(format!(
                "declared column {missing:?} is not in the files' header"
            )));
        }
        Ok(names
            .iter()
            .map(|n| {
                let t = self
                    .columns
                    .iter()
                    .find(|(d, _)| d == n)
                    .map_or(CsvType::Utf8, |(_, t)| *t);
                PlannedColumn::csv(n, t)
            })
            .collect())
    }
}

/// The names of the first record in `head`, the first bytes of a file, or
/// `None` when `head` ends inside it and more bytes are needed. A small
/// scanner of its own: the record decoder of Arrow cannot tell an empty
/// field from a missing one. O(bytes of the record).
///
/// # Errors
///
/// `Format` for an empty file, an empty name or bytes that are not UTF-8.
pub fn header_names(
    options: &CsvOptions,
    head: &[u8],
    whole: bool,
    path: &str,
) -> Result<Option<Vec<String>>> {
    let bad = |reason: &str| Error::Format {
        path: path.to_owned(),
        reason: reason.to_owned(),
    };
    let head = head.strip_prefix(b"\xef\xbb\xbf").unwrap_or(head);
    let mut names = Vec::new();
    let mut field = Vec::new();
    let (mut quoted, mut ended) = (false, false);
    let mut bytes = head.iter().copied().peekable();
    while let Some(b) = bytes.next() {
        if quoted {
            if Some(b) == options.escape {
                field.extend(bytes.next());
            } else if b == options.quote {
                if bytes.next_if_eq(&options.quote).is_some() {
                    field.push(b);
                } else {
                    quoted = false;
                }
            } else {
                field.push(b);
            }
        } else if b == options.quote {
            quoted = true;
        } else if b == options.delimiter {
            names.push(std::mem::take(&mut field));
        } else if b == b'\n' {
            ended = true;
            break;
        } else if b != b'\r' {
            field.push(b);
        }
    }
    if !ended && !whole {
        return Ok(None);
    }
    if head.is_empty() {
        return Err(bad("the file is empty; a CSV dataset needs a header"));
    }
    names.push(field);
    let names = names
        .into_iter()
        .map(|n| String::from_utf8(n).map_err(|_| bad("the header is not UTF-8")))
        .collect::<Result<Vec<_>>>()?;
    if names.iter().any(String::is_empty) {
        return Err(bad("the header has an empty column name"));
    }
    Ok(Some(names))
}

fn text_schema(width: usize) -> SchemaRef {
    Arc::new(Schema::new(
        (0..width)
            .map(|i| Field::new(format!("c{i}"), DataType::Utf8, true))
            .collect::<Vec<_>>(),
    ))
}

fn format_error(path: &str, e: &arrow_schema::ArrowError) -> Error {
    Error::Format {
        path: path.to_owned(),
        reason: e.to_string(),
    }
}

/// The read of one CSV file.
pub struct CsvPart {
    path: String,
    options: CsvOptions,
    file_columns: Vec<String>,
    columns: Vec<PlannedColumn>,
    projection: Vec<usize>,
    schema: SchemaRef,
    input: BoxStream<'static, Result<Bytes>>,
    pending: Bytes,
    decoder: Decoder,
    header_left: bool,
    limit_bytes: usize,
    max_rows: usize,
    fed: u64,
    rows: u64,
    done: bool,
}

impl std::fmt::Debug for CsvPart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CsvPart")
            .field("path", &self.path)
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

impl CsvPart {
    /// Starts the read of a file whose columns are `file_columns`, handing
    /// out `columns` (a subset, in plan order) with `schema`.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` when a planned column is not in the file.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        path: String,
        options: CsvOptions,
        file_columns: Vec<String>,
        columns: Vec<PlannedColumn>,
        schema: SchemaRef,
        input: BoxStream<'static, Result<Bytes>>,
        limit_bytes: usize,
        max_rows: usize,
    ) -> Result<Self> {
        let projection = columns
            .iter()
            .map(|c| {
                file_columns
                    .iter()
                    .position(|n| *n == c.name)
                    .ok_or_else(|| {
                        Error::InvalidRequest(format!("column {:?} is not in {path}", c.name))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let header_left = options.header;
        let width = file_columns.len();
        let decoder = options
            .builder(text_schema(width))
            .with_batch_size(if header_left {
                1
            } else {
                FIRST_BATCH_ROWS.min(max_rows.max(1))
            })
            .build_decoder();
        Ok(Self {
            path,
            options,
            file_columns,
            columns,
            projection,
            schema,
            input,
            pending: Bytes::new(),
            decoder,
            header_left,
            limit_bytes,
            max_rows,
            fed: 0,
            rows: 0,
            done: false,
        })
    }

    /// Rows handed out so far, header excluded.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Feeds bytes until the decoder holds a full batch or the file ends;
    /// returns whether it is at the end.
    async fn fill(&mut self) -> Result<bool> {
        while self.decoder.capacity() != 0 {
            if self.pending.is_empty() {
                let Some(chunk) = self.input.next().await else {
                    self.decoder.decode(&[]).map_err(|e| self.value_error(&e))?;
                    return Ok(true);
                };
                self.pending = chunk?;
            }
            let used = self
                .decoder
                .decode(&self.pending)
                .map_err(|e| self.value_error(&e))?;
            self.fed += used as u64;
            let _ = self.pending.split_to(used);
        }
        Ok(false)
    }

    fn value_error(&self, e: &arrow_schema::ArrowError) -> Error {
        format_error(&self.path, e)
    }

    /// The next batch, or `None` at the end of the file.
    ///
    /// # Errors
    ///
    /// `Format` for malformed CSV or a header that is not the plan's,
    /// `Value` for a value that does not parse, `ObjectChanged` when the
    /// file was rewritten.
    pub async fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.header_left {
            self.header_left = false;
            self.fill().await?;
            let Some(h) = self.decoder.flush().map_err(|e| self.value_error(&e))? else {
                return Err(self.header_error("the file is empty"));
            };
            let mut names: Vec<String> = h
                .columns()
                .iter()
                .map(|c| {
                    let c = c.as_string::<i32>();
                    if c.is_null(0) {
                        String::new()
                    } else {
                        c.value(0).to_owned()
                    }
                })
                .collect();
            if let Some(first) = names.first_mut()
                && first.starts_with('\u{feff}')
            {
                first.drain(..'\u{feff}'.len_utf8());
            }
            if names != self.file_columns {
                return Err(self.header_error(&format!(
                    "the header is {names:?}, the plan's is {:?}",
                    self.file_columns
                )));
            }
            self.fed = 0;
            self.rebuild(FIRST_BATCH_ROWS);
        }
        if self.done {
            return Ok(None);
        }
        let end = self.fill().await?;
        let Some(text) = self.decoder.flush().map_err(|e| self.value_error(&e))? else {
            self.done = true;
            return Ok(None);
        };
        if end {
            self.done = true;
        } else {
            let next = rows_per_batch(
                self.fed,
                text.num_rows() as u64,
                self.limit_bytes,
                self.max_rows,
            );
            self.rebuild(next);
        }
        self.fed = 0;
        let mut out: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for (col, &i) in self.columns.iter().zip(&self.projection) {
            let t = col.csv_type.unwrap_or(CsvType::Utf8);
            let a = t
                .convert(text.column(i).as_string::<i32>())
                .map_err(|(row, reason)| Error::Value {
                    path: self.path.clone(),
                    column: col.name.clone(),
                    row: self.rows + row as u64,
                    reason,
                })?;
            out.push(a);
        }
        let n = text.num_rows();
        self.rows += n as u64;
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            out,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(n)),
        )
        .map_err(|e| self.value_error(&e))?;
        Ok(Some(batch))
    }

    fn rebuild(&mut self, rows: usize) {
        self.decoder = self
            .options
            .builder(text_schema(self.file_columns.len()))
            .with_batch_size(rows.max(1))
            .build_decoder();
    }

    fn header_error(&self, why: &str) -> Error {
        Error::Format {
            path: self.path.clone(),
            reason: format!("{why}; a new plan is needed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::types::Int64Type;
    use futures_util::stream;

    use super::*;
    use crate::types::arrow_schema;

    fn opts() -> CsvOptions {
        CsvOptions::default()
    }

    fn input(chunks: &[&'static [u8]]) -> BoxStream<'static, Result<Bytes>> {
        stream::iter(
            chunks
                .iter()
                .map(|c| Ok(Bytes::from_static(c)))
                .collect::<Vec<_>>(),
        )
        .boxed()
    }

    fn part(
        options: CsvOptions,
        file: &[&str],
        cols: Vec<PlannedColumn>,
        chunks: &[&'static [u8]],
        limit: usize,
        rows: usize,
    ) -> CsvPart {
        let schema = arrow_schema(&cols);
        CsvPart::new(
            "d/a.csv".into(),
            options,
            file.iter().map(|s| (*s).to_owned()).collect(),
            cols,
            schema,
            input(chunks),
            limit,
            rows,
        )
        .unwrap()
    }

    async fn all(p: &mut CsvPart) -> Result<Vec<RecordBatch>> {
        let mut out = Vec::new();
        while let Some(b) = p.next_batch().await? {
            out.push(b);
        }
        Ok(out)
    }

    #[test]
    fn headers_are_read_from_the_first_bytes() {
        let o = opts();
        assert_eq!(
            header_names(&o, b"\xef\xbb\xbfid,name\n1,a\n", false, "p").unwrap(),
            Some(vec!["id".to_owned(), "name".to_owned()])
        );
        assert_eq!(header_names(&o, b"id,na", false, "p").unwrap(), None);
        assert_eq!(
            header_names(&o, b"id,\"a,b\"", true, "p").unwrap(),
            Some(vec!["id".to_owned(), "a,b".to_owned()])
        );
        assert!(header_names(&o, b"", true, "p").is_err());
        assert!(header_names(&o, b"id,,x\n", true, "p").is_err());
        assert!(header_names(&o, b"id,\xff\n", true, "p").is_err());
        assert_eq!(
            header_names(&o, b"\"a\"\"b\",c\r\nx", false, "p").unwrap(),
            Some(vec!["a\"b".to_owned(), "c".to_owned()])
        );
        let esc = CsvOptions {
            escape: Some(b'\\'),
            ..opts()
        };
        assert_eq!(
            header_names(&esc, b"\"a\\\"b\"\n", false, "p").unwrap(),
            Some(vec!["a\"b".to_owned()])
        );
        assert_eq!(header_names(&o, b"\"a\nb", false, "p").unwrap(), None);
        assert_eq!(header_names(&esc, b"\"a\\", false, "p").unwrap(), None);
        assert_eq!(
            header_names(&o, b"a\rb\n", false, "p").unwrap(),
            Some(vec!["ab".to_owned()])
        );
        let tab = CsvOptions {
            delimiter: b'\t',
            ..opts()
        };
        assert_eq!(
            header_names(&tab, b"a\tb\n", false, "p").unwrap(),
            Some(vec!["a".to_owned(), "b".to_owned()])
        );
    }

    #[test]
    fn declared_columns_must_exist() {
        let o = CsvOptions {
            columns: vec![("n".into(), CsvType::Int64)],
            ..opts()
        };
        let cols = o.plan_columns(&["s".into(), "n".into()]).unwrap();
        assert_eq!(cols[0].csv_type, Some(CsvType::Utf8));
        assert_eq!(cols[1].data_type, DataType::Int64);
        assert!(o.plan_columns(&["s".into()]).is_err());
    }

    #[tokio::test]
    async fn records_split_across_chunks_decode_with_types() {
        let o = CsvOptions {
            columns: vec![("n".into(), CsvType::Int64)],
            ..opts()
        };
        let cols = o.plan_columns(&["s".into(), "n".into()]).unwrap();
        let mut p = part(
            o,
            &["s", "n"],
            cols,
            &[b"s,n\nx,", b"1\n\"y\n z\",2\n,\n"],
            1 << 20,
            100,
        );
        let b = all(&mut p).await.unwrap();
        assert_eq!(b.len(), 1);
        let b = &b[0];
        assert_eq!(b.num_rows(), 3);
        assert_eq!(b.column(0).as_string::<i32>().value(1), "y\n z");
        assert!(b.column(0).is_null(2) && b.column(1).is_null(2));
        assert_eq!(b.column(1).as_primitive::<Int64Type>().value(1), 2);
        assert_eq!(p.rows(), 3);
        assert!(p.next_batch().await.unwrap().is_none());
        let shown = format!("{p:?}");
        assert!(
            shown.contains("d/a.csv") && shown.contains("rows: 3"),
            "{shown}"
        );
    }

    #[tokio::test]
    async fn batches_follow_the_byte_limit() {
        let o = opts();
        let cols = o.plan_columns(&["a".into()]).unwrap();
        let body: &'static [u8] = Box::leak(
            std::iter::once("a\n".to_owned())
                .chain((0..5000).map(|i| format!("{i:09}\n")))
                .collect::<String>()
                .into_bytes()
                .into_boxed_slice(),
        );
        let mut p = part(o, &["a"], cols, &[body], 1000, 10_000);
        let b = all(&mut p).await.unwrap();
        assert_eq!(b[0].num_rows(), FIRST_BATCH_ROWS);
        assert_eq!(b[1].num_rows(), 100);
        assert_eq!(b.iter().map(RecordBatch::num_rows).sum::<usize>(), 5000);
    }

    #[tokio::test]
    async fn projection_and_headerless_files() {
        let o = CsvOptions {
            header: false,
            columns: vec![("a".into(), CsvType::Utf8), ("b".into(), CsvType::Int64)],
            ..opts()
        };
        let cols = vec![PlannedColumn::csv("b", CsvType::Int64)];
        let mut p = part(o, &["a", "b"], cols, &[b"x,1\ny,2"], 1 << 20, 100);
        let b = all(&mut p).await.unwrap();
        assert_eq!(b[0].num_columns(), 1);
        assert_eq!(
            b[0].column(0).as_primitive::<Int64Type>().values().to_vec(),
            vec![1, 2]
        );
    }

    #[tokio::test]
    async fn faults_name_the_file_the_column_and_the_row() {
        let o = CsvOptions {
            columns: vec![("n".into(), CsvType::Int64)],
            ..opts()
        };
        let cols = o.plan_columns(&["n".into()]).unwrap();
        let mut p = part(
            o.clone(),
            &["n"],
            cols.clone(),
            &[b"n\n1\n2\nx\n"],
            1 << 20,
            100,
        );
        let e = all(&mut p).await.unwrap_err().to_string();
        assert_eq!(
            e,
            "d/a.csv, column \"n\", row 2: \"x\": invalid digit found in string"
        );

        let mut p = part(o.clone(), &["n"], cols.clone(), &[b"m\n1\n"], 1 << 20, 100);
        let e = all(&mut p).await.unwrap_err().to_string();
        assert!(
            e.contains("the header is [\"m\"], the plan's is [\"n\"]"),
            "{e}"
        );

        let mut p = part(
            o.clone(),
            &["n"],
            cols.clone(),
            &[b"n\n1,2\n"],
            1 << 20,
            100,
        );
        assert!(matches!(
            all(&mut p).await.unwrap_err(),
            Error::Format { .. }
        ));

        let mut p = part(o.clone(), &["n"], cols.clone(), &[], 1 << 20, 100);
        assert!(all(&mut p).await.unwrap_err().to_string().contains("empty"));

        let schema = arrow_schema(&cols);
        let e = CsvPart::new(
            "p".into(),
            o,
            vec!["z".into()],
            cols,
            schema,
            input(&[]),
            1,
            1,
        )
        .unwrap_err();
        assert!(matches!(e, Error::InvalidRequest(_)));
    }
}
