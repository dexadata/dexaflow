//! The messages of the `pgoutput` plugin, protocol version 1: what the
//! server writes inside each `XLogData` of a logical replication stream.
//! Parsing never reads past the message and never panics on a short one.

use bytes::Bytes;

/// One column value of a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Cell {
    /// SQL null.
    Null,
    /// A stored value the change did not touch, which the log leaves out.
    Unchanged,
    /// The value as text: its type has no binary form.
    Text(Bytes),
    /// The value in the binary form of the type's send function, the same
    /// bytes a binary COPY carries.
    Binary(Bytes),
}

/// One column of a relation message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Column {
    /// Whether the column is part of the replica identity.
    pub(crate) key: bool,
    /// Name.
    pub(crate) name: String,
    /// Type OID.
    pub(crate) type_oid: u32,
    /// Type modifier.
    pub(crate) typmod: i32,
}

/// A table as the log describes it before its first row and after every
/// change of its definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Relation {
    /// OID of the relation.
    pub(crate) oid: u32,
    /// Schema.
    pub(crate) namespace: String,
    /// Name.
    pub(crate) name: String,
    /// Replica identity setting: `d`, `n`, `f` or `i`.
    pub(crate) identity: u8,
    /// Columns, in attribute order.
    pub(crate) columns: Vec<Column>,
}

/// The old row an update or a delete carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Old {
    /// Only the replica identity columns have values; the others are null.
    pub(crate) key_only: bool,
    /// One cell per column of the relation.
    pub(crate) cells: Vec<Cell>,
}

/// One message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Message {
    /// A committed transaction starts.
    Begin {
        /// LSN of its commit record.
        final_lsn: u64,
        /// Commit time, microseconds since 2000-01-01.
        commit_micros: i64,
        /// Transaction id.
        xid: u32,
    },
    /// The open transaction is whole.
    Commit {
        /// LSN of the commit record.
        commit_lsn: u64,
    },
    /// A table's definition.
    Relation(Relation),
    /// A row inserted.
    Insert {
        /// OID of the relation.
        relation: u32,
        /// The row.
        new: Vec<Cell>,
    },
    /// A row updated.
    Update {
        /// OID of the relation.
        relation: u32,
        /// The old row: its key when the key changed, the whole row under
        /// `REPLICA IDENTITY FULL`, nothing otherwise.
        old: Option<Old>,
        /// The row after the update.
        new: Vec<Cell>,
    },
    /// A row deleted.
    Delete {
        /// OID of the relation.
        relation: u32,
        /// The row that was deleted.
        old: Old,
    },
    /// Tables truncated.
    Truncate {
        /// OIDs of the relations.
        relations: Vec<u32>,
    },
    /// A message that carries no change: an origin, a type or a logical
    /// message.
    Other,
}

/// A checked read position over one message.
struct Reader {
    data: Bytes,
    at: usize,
}

impl Reader {
    fn take(&mut self, n: usize) -> Result<Bytes, String> {
        let end = self
            .at
            .checked_add(n)
            .filter(|end| *end <= self.data.len())
            .ok_or_else(|| format!("message cut short at byte {}", self.data.len()))?;
        let out = self.data.slice(self.at..end);
        self.at = end;
        Ok(out)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], String> {
        let bytes = self.take(N)?;
        let mut out = [0; N];
        out.copy_from_slice(&bytes);
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.array::<1>()?[0])
    }

    fn i16(&mut self) -> Result<i16, String> {
        Ok(i16::from_be_bytes(self.array()?))
    }

    fn i32(&mut self) -> Result<i32, String> {
        Ok(i32::from_be_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn i64(&mut self) -> Result<i64, String> {
        Ok(i64::from_be_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    /// A count the server writes as a signed number.
    fn count(&mut self, wide: bool) -> Result<usize, String> {
        let n = if wide {
            self.i32()?
        } else {
            i32::from(self.i16()?)
        };
        usize::try_from(n).map_err(|_| format!("negative count {n}"))
    }

    fn string(&mut self) -> Result<String, String> {
        let rest = &self.data[self.at..];
        let len = rest
            .iter()
            .position(|b| *b == 0)
            .ok_or_else(|| "text without its end".to_owned())?;
        let text = std::str::from_utf8(&rest[..len])
            .map_err(|e| format!("text is not UTF-8: {e}"))?
            .to_owned();
        self.at += len + 1;
        Ok(text)
    }

    fn tuple(&mut self) -> Result<Vec<Cell>, String> {
        let n = self.count(false)?;
        let mut cells = Vec::with_capacity(n);
        for _ in 0..n {
            let cell = match self.u8()? {
                b'n' => Cell::Null,
                b'u' => Cell::Unchanged,
                b't' => {
                    let len = self.count(true)?;
                    Cell::Text(self.take(len)?)
                }
                b'b' => {
                    let len = self.count(true)?;
                    Cell::Binary(self.take(len)?)
                }
                other => return Err(format!("unknown value kind {:?}", char::from(other))),
            };
            cells.push(cell);
        }
        Ok(cells)
    }

    fn end(&self) -> Result<(), String> {
        if self.at == self.data.len() {
            Ok(())
        } else {
            Err(format!(
                "{} bytes after the end of the message",
                self.data.len() - self.at
            ))
        }
    }
}

/// Parses one message.
///
/// # Errors
///
/// The reason, when the bytes are not a whole message of protocol
/// version 1.
pub(crate) fn parse(data: Bytes) -> Result<Message, String> {
    let mut r = Reader { data, at: 0 };
    let message = match r.u8()? {
        b'B' => {
            let final_lsn = r.u64()?;
            let commit_micros = r.i64()?;
            let xid = r.u32()?;
            Message::Begin {
                final_lsn,
                commit_micros,
                xid,
            }
        }
        b'C' => {
            let _flags = r.u8()?;
            let commit_lsn = r.u64()?;
            let _end_lsn = r.u64()?;
            let _commit_micros = r.i64()?;
            Message::Commit { commit_lsn }
        }
        b'R' => Message::Relation(relation(&mut r)?),
        b'I' => {
            let relation = r.u32()?;
            expect(r.u8()?, b'N')?;
            Message::Insert {
                relation,
                new: r.tuple()?,
            }
        }
        b'U' => {
            let relation = r.u32()?;
            let mut kind = r.u8()?;
            let mut old = None;
            if kind == b'K' || kind == b'O' {
                old = Some(Old {
                    key_only: kind == b'K',
                    cells: r.tuple()?,
                });
                kind = r.u8()?;
            }
            expect(kind, b'N')?;
            Message::Update {
                relation,
                old,
                new: r.tuple()?,
            }
        }
        b'D' => {
            let relation = r.u32()?;
            let kind = r.u8()?;
            if kind != b'K' && kind != b'O' {
                return Err(format!("unknown old row kind {:?}", char::from(kind)));
            }
            Message::Delete {
                relation,
                old: Old {
                    key_only: kind == b'K',
                    cells: r.tuple()?,
                },
            }
        }
        b'T' => {
            let n = r.count(true)?;
            let _options = r.u8()?;
            let mut relations = Vec::with_capacity(n);
            for _ in 0..n {
                relations.push(r.u32()?);
            }
            Message::Truncate { relations }
        }
        // An origin, a type and a logical message change no row. They are
        // not read to their end, so the check below is skipped.
        b'O' | b'Y' | b'M' => return Ok(Message::Other),
        other => return Err(format!("unknown message {:?}", char::from(other))),
    };
    r.end()?;
    Ok(message)
}

fn expect(got: u8, want: u8) -> Result<(), String> {
    if got == want {
        Ok(())
    } else {
        Err(format!(
            "expected {:?}, found {:?}",
            char::from(want),
            char::from(got)
        ))
    }
}

fn relation(r: &mut Reader) -> Result<Relation, String> {
    let oid = r.u32()?;
    let namespace = r.string()?;
    let name = r.string()?;
    let identity = r.u8()?;
    let n = r.count(false)?;
    let mut columns = Vec::with_capacity(n);
    for _ in 0..n {
        let flags = r.u8()?;
        let name = r.string()?;
        let type_oid = r.u32()?;
        let typmod = r.i32()?;
        columns.push(Column {
            key: flags & 1 == 1,
            name,
            type_oid,
            typmod,
        });
    }
    Ok(Relation {
        oid,
        // The server writes an empty schema for `pg_catalog`.
        namespace: if namespace.is_empty() {
            "pg_catalog".to_owned()
        } else {
            namespace
        },
        name,
        identity,
        columns,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use bytes::Bytes;

    use super::{Cell, Column, Message, Old, Relation, parse};

    /// Builds messages the way the server writes them.
    #[derive(Default)]
    pub(crate) struct Wire(pub(crate) Vec<u8>);

    impl Wire {
        pub(crate) fn new(kind: u8) -> Self {
            Self(vec![kind])
        }
        pub(crate) fn u8(mut self, v: u8) -> Self {
            self.0.push(v);
            self
        }
        pub(crate) fn i16(mut self, v: i16) -> Self {
            self.0.extend_from_slice(&v.to_be_bytes());
            self
        }
        pub(crate) fn i32(mut self, v: i32) -> Self {
            self.0.extend_from_slice(&v.to_be_bytes());
            self
        }
        pub(crate) fn u32(mut self, v: u32) -> Self {
            self.0.extend_from_slice(&v.to_be_bytes());
            self
        }
        pub(crate) fn u64(mut self, v: u64) -> Self {
            self.0.extend_from_slice(&v.to_be_bytes());
            self
        }
        pub(crate) fn i64(mut self, v: i64) -> Self {
            self.0.extend_from_slice(&v.to_be_bytes());
            self
        }
        pub(crate) fn text(mut self, v: &str) -> Self {
            self.0.extend_from_slice(v.as_bytes());
            self.0.push(0);
            self
        }
        pub(crate) fn tuple(mut self, cells: &[Cell]) -> Self {
            self = self.i16(i16::try_from(cells.len()).unwrap());
            for c in cells {
                match c {
                    Cell::Null => self.0.push(b'n'),
                    Cell::Unchanged => self.0.push(b'u'),
                    Cell::Text(v) | Cell::Binary(v) => {
                        self.0.push(if matches!(c, Cell::Text(_)) {
                            b't'
                        } else {
                            b'b'
                        });
                        self = self.i32(i32::try_from(v.len()).unwrap());
                        self.0.extend_from_slice(v);
                    }
                }
            }
            self
        }
        pub(crate) fn done(self) -> Bytes {
            Bytes::from(self.0)
        }
    }

    pub(crate) fn binary(v: &[u8]) -> Cell {
        Cell::Binary(Bytes::copy_from_slice(v))
    }

    #[test]
    fn a_transaction_begins_with_its_commit_position_and_ends_with_it() {
        let begin = Wire::new(b'B').u64(0x16_0000_0010).i64(77).u32(742).done();
        assert_eq!(
            parse(begin),
            Ok(Message::Begin {
                final_lsn: 0x16_0000_0010,
                commit_micros: 77,
                xid: 742
            })
        );
        let commit = Wire::new(b'C')
            .u8(0)
            .u64(0x16_0000_0010)
            .u64(0x16_0000_0040)
            .i64(77)
            .done();
        assert_eq!(
            parse(commit),
            Ok(Message::Commit {
                commit_lsn: 0x16_0000_0010
            })
        );
    }

    #[test]
    fn a_relation_names_its_columns_keys_and_types() {
        let wire = Wire::new(b'R')
            .u32(16_390)
            .text("public")
            .text("orders")
            .u8(b'd')
            .i16(2)
            .u8(1)
            .text("id")
            .u32(20)
            .i32(-1)
            .u8(0)
            .text("total")
            .u32(1700)
            .i32(655_366)
            .done();
        assert_eq!(
            parse(wire),
            Ok(Message::Relation(Relation {
                oid: 16_390,
                namespace: "public".into(),
                name: "orders".into(),
                identity: b'd',
                columns: vec![
                    Column {
                        key: true,
                        name: "id".into(),
                        type_oid: 20,
                        typmod: -1
                    },
                    Column {
                        key: false,
                        name: "total".into(),
                        type_oid: 1700,
                        typmod: 655_366
                    },
                ],
            }))
        );
    }

    #[test]
    fn a_catalog_relation_gets_its_schema_name() {
        let wire = Wire::new(b'R')
            .u32(1)
            .text("")
            .text("pg_class")
            .u8(b'n')
            .i16(0)
            .done();
        let Ok(Message::Relation(r)) = parse(wire) else {
            panic!("not a relation");
        };
        assert_eq!(r.namespace, "pg_catalog");
    }

    #[test]
    fn rows_carry_null_unchanged_text_and_binary_values() {
        let cells = vec![
            binary(&[0, 0, 0, 7]),
            Cell::Null,
            Cell::Unchanged,
            Cell::Text(Bytes::from_static(b"1.5")),
        ];
        let insert = Wire::new(b'I').u32(9).u8(b'N').tuple(&cells).done();
        assert_eq!(
            parse(insert),
            Ok(Message::Insert {
                relation: 9,
                new: cells.clone()
            })
        );
    }

    #[test]
    fn an_update_carries_no_old_row_its_old_key_or_its_whole_old_row() {
        let new = vec![binary(&[2])];
        let old = vec![binary(&[1])];
        let plain = Wire::new(b'U').u32(9).u8(b'N').tuple(&new).done();
        assert_eq!(
            parse(plain),
            Ok(Message::Update {
                relation: 9,
                old: None,
                new: new.clone()
            })
        );
        for (kind, key_only) in [(b'K', true), (b'O', false)] {
            let wire = Wire::new(b'U')
                .u32(9)
                .u8(kind)
                .tuple(&old)
                .u8(b'N')
                .tuple(&new)
                .done();
            assert_eq!(
                parse(wire),
                Ok(Message::Update {
                    relation: 9,
                    old: Some(Old {
                        key_only,
                        cells: old.clone()
                    }),
                    new: new.clone()
                })
            );
        }
    }

    #[test]
    fn a_delete_carries_the_old_key_or_the_whole_old_row() {
        let old = vec![binary(&[1]), Cell::Null];
        for (kind, key_only) in [(b'K', true), (b'O', false)] {
            let wire = Wire::new(b'D').u32(9).u8(kind).tuple(&old).done();
            assert_eq!(
                parse(wire),
                Ok(Message::Delete {
                    relation: 9,
                    old: Old {
                        key_only,
                        cells: old.clone()
                    }
                })
            );
        }
        let wire = Wire::new(b'D').u32(9).u8(b'N').tuple(&old).done();
        assert!(parse(wire).unwrap_err().contains("old row kind"));
    }

    #[test]
    fn a_truncate_names_its_relations() {
        let wire = Wire::new(b'T').i32(2).u8(0).u32(5).u32(6).done();
        assert_eq!(
            parse(wire),
            Ok(Message::Truncate {
                relations: vec![5, 6]
            })
        );
    }

    #[test]
    fn origins_types_and_logical_messages_change_nothing() {
        for kind in *b"OYM" {
            let wire = Wire::new(kind).u64(1).text("anything").done();
            assert_eq!(parse(wire), Ok(Message::Other));
        }
    }

    #[test]
    fn a_malformed_message_is_an_error_and_never_a_guess() {
        let cases: Vec<(Bytes, &str)> = vec![
            (Bytes::new(), "cut short"),
            (Wire::new(b'B').u64(1).done(), "cut short"),
            (Wire::new(b'S').u32(1).done(), "unknown message"),
            (
                Wire::new(b'I').u32(9).u8(b'X').i16(0).done(),
                "expected 'N'",
            ),
            (
                Wire::new(b'I').u32(9).u8(b'N').i16(1).u8(b'z').done(),
                "unknown value kind",
            ),
            (
                Wire::new(b'I').u32(9).u8(b'N').i16(-1).done(),
                "negative count",
            ),
            (
                Wire::new(b'I')
                    .u32(9)
                    .u8(b'N')
                    .i16(1)
                    .u8(b'b')
                    .i32(8)
                    .u8(1)
                    .done(),
                "cut short",
            ),
            (
                Wire::new(b'I').u32(9).u8(b'N').i16(0).u8(0).done(),
                "after the end",
            ),
            (
                Wire::new(b'U').u32(9).u8(b'K').i16(0).u8(b'O').done(),
                "expected 'N'",
            ),
            (
                {
                    let mut w = Wire::new(b'R').u32(1);
                    w.0.extend_from_slice(b"no end");
                    w.done()
                },
                "without its end",
            ),
            (
                {
                    let mut w = Wire::new(b'R').u32(1);
                    w.0.extend_from_slice(&[0xff, 0xfe, 0]);
                    w.done()
                },
                "not UTF-8",
            ),
        ];
        for (wire, want) in cases {
            let err = parse(wire.clone()).unwrap_err();
            assert!(err.contains(want), "{wire:?}: {err}");
        }
    }
}
