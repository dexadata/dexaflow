//! The initial load of a captured table: its shape from the catalog and
//! its rows in chunks by key.
//!
//! A chunk is one plain read in a read only transaction: no lock beyond
//! the one every read takes, no write on the source, and no snapshot held
//! between two chunks. The rows come as a binary COPY and decode as the
//! log's rows do, so a loaded row and a logged row of the same table have
//! the same types and values.

use std::collections::HashMap;

use bytes::BytesMut;
use dexaflow_engine_core::{Error, LogChunk, LogTable};
use futures_util::TryStreamExt;
use tokio_postgres::Client;

use super::pgoutput::{Column, Relation};
use super::rows::Shape;
use super::{failed, key_index, shape_of};
use crate::decode::BatchLimits;
use crate::sql::{copy_binary, quote_ident};

const RELATION_SQL: &str = "SELECT c.oid, n.nspname::text, c.relname::text, c.relreplident::text \
     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
     WHERE n.nspname::text || '.' || c.relname::text = $1 AND c.relkind = 'r'";

/// The columns the log carries: no dropped and no generated column.
const COLUMNS_SQL: &str = "SELECT a.attname::text, a.atttypid, a.atttypmod, \
            format_type(a.atttypid, a.atttypmod) \
     FROM pg_attribute a \
     WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' \
     ORDER BY a.attnum";

/// A table as the catalog has it now, in the form the log describes it,
/// and the SQL name of each column's type.
async fn relation(
    client: &Client,
    table: &str,
) -> Result<(Relation, HashMap<String, String>), Error> {
    let row = client
        .query_opt(RELATION_SQL, &[&table])
        .await
        .map_err(failed)?
        .ok_or_else(|| Error::Invalid(format!("table {table} does not exist")))?;
    let oid: u32 = row.try_get(0).map_err(failed)?;
    let identity: String = row.try_get(3).map_err(failed)?;
    let identity = identity.bytes().next().unwrap_or(b'd');
    // The log flags the columns of the replica identity: the key index,
    // every column, or none.
    let flagged = match identity {
        b'd' | b'i' => key_index(client, oid, identity == b'i').await?,
        _ => Vec::new(),
    };
    let mut columns = Vec::new();
    let mut types = HashMap::new();
    for column in client.query(COLUMNS_SQL, &[&oid]).await.map_err(failed)? {
        let name: String = column.try_get(0).map_err(failed)?;
        types.insert(name.clone(), column.try_get(3).map_err(failed)?);
        columns.push(Column {
            key: identity == b'f' || flagged.contains(&name),
            name,
            type_oid: column.try_get(1).map_err(failed)?,
            typmod: column.try_get(2).map_err(failed)?,
        });
    }
    let relation = Relation {
        oid,
        namespace: row.try_get(1).map_err(failed)?,
        name: row.try_get(2).map_err(failed)?,
        identity,
        columns,
    };
    Ok((relation, types))
}

/// The shape of `table` now, the one a reader sends at its next change.
pub(super) async fn shape(client: &Client, table: &str) -> Result<Shape, Error> {
    let (relation, _) = relation(client, table).await?;
    shape_of(client, &mut HashMap::new(), &relation).await
}

/// A string literal.
fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The key a chunk starts after, as text values in key order.
fn key_values(after: &str, key: &[String]) -> Result<Vec<String>, Error> {
    serde_json::from_str::<Vec<String>>(after)
        .ok()
        .filter(|values| values.len() == key.len())
        .ok_or_else(|| Error::Invalid(format!("{after:?} is not a key of the table")))
}

/// The query of one chunk: `select` of the rows after `after` in key
/// order, at most `limit`. The comparison and the order are the key
/// index's own, collation included, so a chunk ends where the next
/// starts whatever the key's types are.
fn chunk_query(
    select: &str,
    relation: &Relation,
    key: &[String],
    types: &HashMap<String, String>,
    after: Option<&[String]>,
    limit: u64,
) -> String {
    let names: Vec<String> = key.iter().map(|k| quote_ident(k)).collect();
    let from = format!(
        "{}.{}",
        quote_ident(&relation.namespace),
        quote_ident(&relation.name)
    );
    let bound = after.map_or_else(String::new, |values| {
        let values: Vec<String> = values
            .iter()
            .zip(key)
            .map(|(value, name)| {
                let ty = types.get(name).map_or("text", String::as_str);
                format!("{}::{ty}", literal(value))
            })
            .collect();
        format!(" WHERE ({}) > ({})", names.join(", "), values.join(", "))
    });
    format!(
        "SELECT {select} FROM {from}{bound} ORDER BY {} LIMIT {limit}",
        names.join(", ")
    )
}

/// Reads one chunk of `table`.
pub(super) async fn chunk(
    client: &Client,
    table: &LogTable,
    after: Option<&str>,
    rows: u64,
    limits: BatchLimits,
) -> Result<LogChunk, Error> {
    client
        .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .await
        .map_err(failed)?;
    let (relation, types) = relation(client, &table.table).await?;
    let shape = shape_of(client, &mut HashMap::new(), &relation).await?;
    if shape.table != *table {
        return Err(Error::store(format!(
            "table {} changed while it was loaded",
            table.table
        )));
    }
    let key = &table.key;
    let after = after.map(|a| key_values(a, key)).transpose()?;
    let columns: Vec<String> = relation
        .columns
        .iter()
        .map(|c| quote_ident(&c.name))
        .collect();
    let select = chunk_query(
        &columns.join(", "),
        &relation,
        key,
        &types,
        after.as_deref(),
        rows,
    );
    let raw: BytesMut = client
        .copy_out(copy_binary(&select).as_str())
        .await
        .map_err(failed)?
        .try_fold(BytesMut::new(), |mut all, part| async move {
            all.extend_from_slice(&part);
            Ok(all)
        })
        .await
        .map_err(failed)?;
    let wanted = usize::try_from(rows).unwrap_or(usize::MAX);
    let batch = shape.read_batch(raw.freeze(), wanted, limits)?;

    // The key of the chunk's last row, and whether a row follows it: the
    // same read in the same snapshot, from the last row on.
    let texts: Vec<String> = key
        .iter()
        .map(|k| format!("{}::text", quote_ident(k)))
        .collect();
    let ends = chunk_query(
        &texts.join(", "),
        &relation,
        key,
        &types,
        after.as_deref(),
        2,
    );
    let offset = batch.num_rows().saturating_sub(1);
    let ends = client
        .query(&format!("{ends} OFFSET {offset}"), &[])
        .await
        .map_err(failed)?;
    let next = match ends.as_slice() {
        [last, _more] => {
            let mut values = Vec::with_capacity(key.len());
            for i in 0..key.len() {
                values.push(last.try_get::<_, String>(i).map_err(failed)?);
            }
            Some(serde_json::Value::from(values).to_string())
        }
        _ => None,
    };
    let as_of: String = client
        .query_one("SELECT pg_current_wal_insert_lsn()::text", &[])
        .await
        .and_then(|row| row.try_get(0))
        .map_err(failed)?;
    client.batch_execute("COMMIT").await.map_err(failed)?;
    Ok(LogChunk { batch, next, as_of })
}
