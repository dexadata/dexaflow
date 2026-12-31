//! The decoded size of Arrow IPC messages, read off their headers before
//! anything is decompressed.

use crate::{Error, Result};

const CONTINUATION: u32 = 0xFFFF_FFFF;

/// The bytes the record batches of the IPC messages in `bytes` take once
/// decoded: the sum of their buffers, each at its uncompressed length when
/// the message is compressed. A message that is not a record batch counts
/// nothing.
///
/// # Errors
///
/// [`Error::Decode`] when the bytes are not IPC messages.
pub(crate) fn decoded_bytes(mut bytes: &[u8]) -> Result<u64> {
    let bad = |what: &str| Error::Decode(format!("a response is not Arrow IPC: {what}"));
    let mut total = 0u64;
    while !bytes.is_empty() {
        let mut len = read_u32(bytes).ok_or_else(|| bad("no message length"))?;
        let mut at = 4;
        if len == CONTINUATION {
            len = read_u32(&bytes[4..]).ok_or_else(|| bad("no message length"))?;
            at = 8;
        }
        if len == 0 {
            // The end of stream marker.
            break;
        }
        let meta_end = at + len as usize;
        let meta = bytes
            .get(at..meta_end)
            .ok_or_else(|| bad("a message header past the end"))?;
        let message =
            arrow_ipc::root_as_message(meta).map_err(|e| bad(&format!("message header: {e}")))?;
        let body_len =
            usize::try_from(message.bodyLength()).map_err(|_| bad("a negative body length"))?;
        let body = bytes
            .get(meta_end..meta_end.saturating_add(body_len))
            .ok_or_else(|| bad("a message body past the end"))?;
        if let Some(batch) = message.header_as_record_batch() {
            let compressed = batch.compression().is_some();
            for b in batch.buffers().into_iter().flatten() {
                let (offset, length) = (
                    usize::try_from(b.offset()).map_err(|_| bad("a negative buffer offset"))?,
                    u64::try_from(b.length()).map_err(|_| bad("a negative buffer length"))?,
                );
                total = total.saturating_add(if compressed && length >= 8 {
                    // A compressed buffer starts with its uncompressed
                    // length, -1 when it was left uncompressed.
                    let prefix = body
                        .get(offset..offset + 8)
                        .and_then(|p| <[u8; 8]>::try_from(p).ok())
                        .ok_or_else(|| bad("a buffer past the body"))?;
                    match i64::from_le_bytes(prefix) {
                        -1 => length - 8,
                        n => u64::try_from(n).map_err(|_| bad("a negative buffer length"))?,
                    }
                } else {
                    length
                });
            }
        }
        bytes = &bytes[meta_end + body_len..];
    }
    Ok(total)
}

fn read_u32(bytes: &[u8]) -> Option<u32> {
    bytes
        .get(..4)
        .and_then(|b| <[u8; 4]>::try_from(b).ok())
        .map(u32::from_le_bytes)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_ipc::CompressionType;
    use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    fn message(compression: Option<CompressionType>) -> (Vec<u8>, usize) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("s", DataType::Utf8, true),
        ]));
        let ids = Int64Array::from_iter_values(0..10_000);
        let s = StringArray::from_iter_values((0..10_000).map(|_| "x".repeat(50)));
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids), Arc::new(s)]).unwrap();
        let options = IpcWriteOptions::default()
            .try_with_compression(compression)
            .unwrap();
        let mut w = StreamWriter::try_new_with_options(Vec::new(), &schema, options).unwrap();
        let schema_len = w.get_ref().len();
        w.write(&batch).unwrap();
        w.flush().unwrap();
        let all = w.get_ref().clone();
        (all[schema_len..].to_vec(), batch.get_array_memory_size())
    }

    #[test]
    fn an_uncompressed_batch_counts_its_buffers() {
        let (bytes, memory) = message(None);
        let n = decoded_bytes(&bytes).unwrap();
        // The offsets, the string bytes and the ids, padded.
        assert!(n >= 10_000 * 8 + 10_001 * 4 + 500_000, "{n}");
        assert!(n <= memory as u64 + 1024, "{n} {memory}");
    }

    #[test]
    fn a_compressed_batch_counts_its_uncompressed_length() {
        let (plain, _) = message(None);
        let (zstd, _) = message(Some(CompressionType::ZSTD));
        assert!(
            zstd.len() * 5 < plain.len(),
            "{} {}",
            zstd.len(),
            plain.len()
        );
        let (a, b) = (
            decoded_bytes(&plain).unwrap(),
            decoded_bytes(&zstd).unwrap(),
        );
        // Padding differs; the data does not.
        assert!(a.abs_diff(b) < 64, "{a} {b}");
    }

    #[test]
    fn a_buffer_left_uncompressed_counts_its_bytes_without_the_prefix() {
        // Values ZSTD cannot shrink are written raw, after a -1 prefix.
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let mut x = 0x9E37_79B9_7F4A_7C15_u64;
        let values = Int64Array::from_iter_values((0..4096).map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x.cast_signed()
        }));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)]).unwrap();
        let options = IpcWriteOptions::default()
            .try_with_compression(Some(CompressionType::ZSTD))
            .unwrap();
        let mut w = StreamWriter::try_new_with_options(Vec::new(), &schema, options).unwrap();
        let head = w.get_ref().len();
        w.write(&batch).unwrap();
        w.flush().unwrap();
        assert_eq!(decoded_bytes(&w.get_ref()[head..]).unwrap(), 4096 * 8);
    }

    #[test]
    fn a_schema_message_and_an_end_marker_count_nothing() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let mut w = StreamWriter::try_new(Vec::new(), &schema).unwrap();
        w.finish().unwrap();
        assert_eq!(decoded_bytes(w.get_ref()).unwrap(), 0);
        assert_eq!(decoded_bytes(&[]).unwrap(), 0);
    }

    #[test]
    fn bytes_that_are_not_ipc_fail() {
        let (bytes, _) = message(None);
        for cut in [
            &bytes[..2],
            &bytes[..6],
            &bytes[..40],
            &bytes[..bytes.len() - 1],
        ] {
            assert!(
                matches!(decoded_bytes(cut), Err(Error::Decode(_))),
                "{}",
                cut.len()
            );
        }
        assert!(decoded_bytes(&[0xFF, 0xFF, 0xFF, 0xFF, 0x10, 0, 0, 0, 1, 2, 3]).is_err());
    }
}
