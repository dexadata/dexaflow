//! What a statement of the binlog does to a captured table that no row
//! event shows.
//!
//! The reader takes every shape from the table maps and never from DDL
//! (rule R3). But some statements change rows and log no row events for
//! them: `TRUNCATE` empties a table, `DROP TABLE` and `DROP DATABASE` end
//! it, `RENAME TABLE` (or `ALTER TABLE ... RENAME`) moves it away or puts
//! another table under a captured name, and the `ALTER TABLE` forms that
//! drop, truncate or exchange partitions or discard or import a tablespace
//! remove rows unlogged. The reader reports a truncate to the driver and
//! holds the table for the rest. This module reads such a statement only
//! for the names it touches, and errs on the side of naming a table: a
//! false match holds a table, a missed one loses deletes.
use std::collections::HashSet;

/// One piece of a statement.
#[derive(Debug, Clone, PartialEq)]
enum Token {
    /// A name or a keyword; quoted names are never keywords.
    Word {
        text: String,
        quoted: bool,
    },
    Dot,
    Other,
}

impl Token {
    fn keyword(&self) -> Option<String> {
        match self {
            Self::Word {
                text,
                quoted: false,
            } => Some(text.to_ascii_uppercase()),
            _ => None,
        }
    }

    fn is(&self, word: &str) -> bool {
        self.keyword().is_some_and(|k| k == word)
    }
}

fn is_word(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == '$'
}

/// Skips to the end of the line.
fn skip_line(it: &mut std::iter::Peekable<std::str::Chars<'_>>) {
    for c in it.by_ref() {
        if c == '\n' {
            break;
        }
    }
}

/// Splits a statement into words, skipping comments and string literals.
fn tokens(text: &str) -> Vec<Token> {
    let mut it = text.chars().peekable();
    let mut out = Vec::new();
    while let Some(c) = it.next() {
        match c {
            '#' => skip_line(&mut it),
            '-' if it.peek() == Some(&'-') => skip_line(&mut it),
            '/' if it.peek() == Some(&'*') => {
                it.next();
                let mut star = false;
                for c in it.by_ref() {
                    if star && c == '/' {
                        break;
                    }
                    star = c == '*';
                }
            }
            '`' => {
                let mut text = String::new();
                while let Some(c) = it.next() {
                    // A doubled backtick is one inside the name.
                    if c == '`' && it.next_if_eq(&'`').is_none() {
                        break;
                    }
                    text.push(c);
                }
                out.push(Token::Word { text, quoted: true });
            }
            '\'' | '"' => {
                while let Some(x) = it.next() {
                    if x == '\\' {
                        it.next();
                    } else if x == c {
                        break;
                    }
                }
                out.push(Token::Other);
            }
            '.' => out.push(Token::Dot),
            c if is_word(c) => {
                let mut text = String::from(c);
                while let Some(n) = it.next_if(|n| is_word(*n)) {
                    text.push(n);
                }
                out.push(Token::Word {
                    text,
                    quoted: false,
                });
            }
            c if c.is_whitespace() => {}
            _ => out.push(Token::Other),
        }
    }
    out
}

/// Words that sit between the names of the statements read here.
const NOT_NAMES: &[&str] = &[
    "IF",
    "EXISTS",
    "NOT",
    "TEMPORARY",
    "TABLE",
    "TABLES",
    "TO",
    "AS",
    "RESTRICT",
    "CASCADE",
];

/// The qualified names in `tokens`, unqualified ones in `schema`.
fn names(tokens: &[Token], schema: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = tokens;
    while let Some((first, tail)) = rest.split_first() {
        rest = tail;
        let Token::Word { text, .. } = first else {
            continue;
        };
        if first
            .keyword()
            .is_some_and(|k| NOT_NAMES.contains(&k.as_str()))
        {
            continue;
        }
        if let [Token::Dot, Token::Word { text: table, .. }, after @ ..] = rest {
            out.push(format!("{text}.{table}"));
            rest = after;
        } else {
            out.push(format!("{schema}.{text}"));
        }
    }
    out
}

fn captured<'a>(name: &str, tables: &'a HashSet<String>) -> Option<&'a String> {
    tables.iter().find(|t| t.eq_ignore_ascii_case(name))
}

/// What a statement does to a captured table that its row events do not
/// show.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Effect {
    /// Every row is gone and the table is still there.
    Truncated,
    /// Capture of the table cannot go on; the text says why.
    Held(String),
}

/// The reasons the capture driver shows for a held table.
pub(crate) const GONE: &str = "gone";
/// A table renamed into a captured name: another table under that name,
/// as the online schema change tools swap one in.
pub(crate) const REPLACED: &str = "replaced";
/// Rows removed with no log record of them.
pub(crate) const ROWS_REMOVED: &str = "rows removed without a log record";

/// What `text`, run in the default schema `schema`, does to the captured
/// `tables`, one entry per table in statement order; empty when it touches
/// none of them.
#[must_use]
pub(crate) fn effects(schema: &str, text: &str, tables: &HashSet<String>) -> Vec<(String, Effect)> {
    let t = tokens(text);
    let Some(first) = t.first().and_then(Token::keyword) else {
        return Vec::new();
    };
    let mut out: Vec<(String, Effect)> = Vec::new();
    let mut put = |name: &str, effect: Effect| {
        if let Some(table) = captured(name, tables) {
            // A later effect on the same table wins: a swap renames the
            // table away, then another one in.
            out.retain(|(t, _)| t != table);
            out.push((table.clone(), effect));
        }
    };
    match first.as_str() {
        "DROP" => {
            let Some(what) = t
                .iter()
                .skip(1)
                .find(|x| !x.is("TEMPORARY"))
                .and_then(Token::keyword)
            else {
                return out;
            };
            match what.as_str() {
                "TABLE" | "TABLES" => {
                    for n in names(&t[1..], schema) {
                        put(&n, Effect::Held(GONE.into()));
                    }
                }
                "DATABASE" | "SCHEMA" => {
                    let db = t[2..]
                        .iter()
                        .filter(|x| !x.is("IF") && !x.is("EXISTS"))
                        .find_map(|x| match x {
                            Token::Word { text, .. } => Some(text.clone()),
                            _ => None,
                        });
                    if let Some(db) = db {
                        let prefix = format!("{db}.");
                        let mut gone: Vec<&String> = tables
                            .iter()
                            .filter(|t| {
                                t.get(..prefix.len())
                                    .is_some_and(|p| p.eq_ignore_ascii_case(&prefix))
                            })
                            .collect();
                        gone.sort();
                        for g in gone {
                            put(g, Effect::Held(GONE.into()));
                        }
                    }
                }
                _ => {}
            }
        }
        "TRUNCATE" => {
            for n in names(&t[1..], schema) {
                put(&n, Effect::Truncated);
            }
        }
        "RENAME" if t.get(1).is_some_and(|x| x.is("TABLE") || x.is("TABLES")) => {
            for pair in names(&t[2..], schema).chunks(2) {
                if let [from, to] = pair {
                    put(from, Effect::Held(format!("{GONE}: renamed to {to}")));
                    put(to, Effect::Held(REPLACED.into()));
                }
            }
        }
        "ALTER" => {
            let Some(at) = t.iter().position(|x| x.is("TABLE")) else {
                return out;
            };
            let Some(table) = names(&t[at..], schema).into_iter().next() else {
                return out;
            };
            let mut rows_removed = false;
            let mut renamed_to = None;
            for (i, w) in t.windows(2).enumerate() {
                let (a, b) = (&w[0], &w[1]);
                let partition =
                    (a.is("DROP") || a.is("TRUNCATE") || a.is("EXCHANGE")) && b.is("PARTITION");
                // Discarding or importing a tablespace changes rows with
                // no row events too.
                let tablespace = (a.is("DISCARD") || a.is("IMPORT"))
                    && (b.is("TABLESPACE") || b.is("PARTITION"));
                rows_removed |= partition || tablespace;
                if a.is("RENAME") && !(b.is("COLUMN") || b.is("INDEX") || b.is("KEY")) {
                    renamed_to = names(&t[i + 1..], schema).into_iter().next();
                }
            }
            if rows_removed {
                put(&table, Effect::Held(ROWS_REMOVED.into()));
            }
            if let Some(to) = renamed_to {
                put(&table, Effect::Held(format!("{GONE}: renamed to {to}")));
                put(&to, Effect::Held(REPLACED.into()));
            }
        }
        _ => {}
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set() -> HashSet<String> {
        ["app.orders".to_string(), "app.Users".to_string()].into()
    }

    fn check(schema: &str, sql: &str) -> Option<String> {
        effects(schema, sql, &set())
            .into_iter()
            .next()
            .map(|(t, _)| t)
    }

    fn effect(schema: &str, sql: &str) -> Vec<(String, Effect)> {
        effects(schema, sql, &set())
    }

    fn held(table: &str, reason: &str) -> (String, Effect) {
        (table.to_string(), Effect::Held(reason.to_string()))
    }

    #[test]
    fn each_statement_says_what_it_does_to_each_table() {
        let truncated = |t: &str| (t.to_string(), Effect::Truncated);
        for (schema, sql, want) in [
            (
                "app",
                "TRUNCATE TABLE orders",
                vec![truncated("app.orders")],
            ),
            ("app", "truncate users", vec![truncated("app.Users")]),
            (
                "app",
                "DROP TABLE orders, x, users",
                vec![held("app.orders", GONE), held("app.Users", GONE)],
            ),
            (
                "x",
                "DROP DATABASE app",
                vec![held("app.Users", GONE), held("app.orders", GONE)],
            ),
            (
                "app",
                "RENAME TABLE orders TO orders_old",
                vec![held("app.orders", "gone: renamed to app.orders_old")],
            ),
            (
                "app",
                "RENAME TABLE other TO orders",
                vec![held("app.orders", REPLACED)],
            ),
            // The swap of the online schema change tools.
            (
                "app",
                "RENAME TABLE `orders` TO `_orders_del`, `_orders_gho` TO `orders`",
                vec![held("app.orders", REPLACED)],
            ),
            (
                "app",
                "RENAME TABLE users TO x.users, orders TO o2",
                vec![
                    held("app.Users", "gone: renamed to x.users"),
                    held("app.orders", "gone: renamed to app.o2"),
                ],
            ),
            (
                "app",
                "ALTER TABLE orders RENAME TO o2",
                vec![held("app.orders", "gone: renamed to app.o2")],
            ),
            (
                "app",
                "ALTER TABLE other RENAME AS orders",
                vec![held("app.orders", REPLACED)],
            ),
            (
                "app",
                "ALTER TABLE orders DROP PARTITION p0",
                vec![held("app.orders", ROWS_REMOVED)],
            ),
            (
                "app",
                "ALTER TABLE orders IMPORT TABLESPACE",
                vec![held("app.orders", ROWS_REMOVED)],
            ),
            (
                "app",
                "ALTER TABLE orders TRUNCATE PARTITION p0, RENAME TO o3",
                vec![held("app.orders", "gone: renamed to app.o3")],
            ),
            ("app", "DROP", vec![]),
            ("app", "ALTER TABLE", vec![]),
            ("app", "DROP DATABASE", vec![]),
        ] {
            assert_eq!(effect(schema, sql), want, "{sql}");
        }
    }

    #[test]
    fn statements_that_remove_rows_name_the_table() {
        for (schema, sql) in [
            ("app", "DROP TABLE `orders` /* generated by server */"),
            ("other", "drop table if exists app.orders, x"),
            ("other", "DROP TEMPORARY TABLE IF EXISTS `app`.`orders`"),
            ("app", "TRUNCATE TABLE orders"),
            ("app", "truncate orders"),
            ("app", "RENAME TABLE orders TO orders_old"),
            ("x", "RENAME TABLE a TO b, app.orders TO app.o2"),
            ("app", "ALTER TABLE orders RENAME TO o2"),
            ("app", "ALTER TABLE `orders` RENAME o2"),
            ("app", "ALTER TABLE orders DROP PARTITION p0"),
            ("app", "ALTER TABLE orders TRUNCATE PARTITION p0"),
            (
                "app",
                "ALTER TABLE orders EXCHANGE PARTITION p0 WITH TABLE t",
            ),
            ("app", "ALTER TABLE orders DISCARD TABLESPACE"),
            ("app", "ALTER TABLE orders DISCARD PARTITION p0 TABLESPACE"),
            ("app", "ALTER TABLE orders IMPORT TABLESPACE"),
            ("app", "ALTER TABLE orders IMPORT PARTITION p0 TABLESPACE"),
            ("x", "DROP DATABASE app"),
            ("x", "drop schema if exists `app`"),
            ("app", "DROP TABLE users"),
        ] {
            assert!(check(schema, sql).is_some(), "{sql}");
        }
        assert_eq!(
            check("app", "TRUNCATE orders").as_deref(),
            Some("app.orders")
        );
    }

    #[test]
    fn statements_that_keep_rows_name_nothing() {
        for (schema, sql) in [
            ("app", "ALTER TABLE orders ADD COLUMN note text"),
            ("app", "ALTER TABLE orders RENAME COLUMN a TO b"),
            ("app", "ALTER TABLE orders RENAME INDEX a TO b"),
            ("app", "ALTER TABLE orders RENAME KEY a TO b"),
            ("app", "ALTER TABLE orders TABLESPACE ts1"),
            ("app", "ALTER TABLE orders ANALYZE PARTITION p0"),
            ("app", "ALTER TABLE orders DROP COLUMN note"),
            (
                "app",
                "ALTER TABLE orders ADD PARTITION (PARTITION p9 VALUES LESS THAN (9))",
            ),
            ("app", "DROP TABLE other"),
            ("other", "DROP TABLE orders"),
            ("app", "CREATE TABLE orders2 (id int)"),
            ("app", "DROP INDEX i ON orders"),
            ("app", "ALTER TABLE other RENAME TO orders_x"),
            ("app", "RENAME USER a TO orders"),
            ("app", "RENAME TABLE other TO orders_x"),
            ("app", "DROP TABLE `orders2` -- orders"),
            ("app", "DROP TABLE t /* orders */"),
            ("app", "INSERT INTO t VALUES ('DROP TABLE orders')"),
            ("x", "DROP DATABASE application"),
            ("app", ""),
        ] {
            assert_eq!(check(schema, sql), None, "{sql}");
        }
    }

    fn words(text: &str) -> Vec<String> {
        tokens(text)
            .into_iter()
            .map(|t| match t {
                Token::Word { text, quoted: true } => format!("`{text}`"),
                Token::Word { text, .. } => text,
                Token::Dot => ".".into(),
                Token::Other => "?".into(),
            })
            .collect()
    }

    #[test]
    fn statements_split_into_words() {
        for (text, want) in [
            ("a - b", "a ? b"),
            ("a -- b\nc", "a c"),
            ("a -- b", "a"),
            ("-- b\nc", "c"),
            ("a # b\nc", "a c"),
            ("a # b", "a"),
            ("a /* b */ c", "a c"),
            ("/* b */ c", "c"),
            ("a /*/ b */ c", "a c"),
            ("a /* b ** / */ c", "a c"),
            ("a /* b", "a"),
            ("a / b * c", "a ? b ? c"),
            ("`a``b` c", "`a`b` c"),
            ("`a.b`.c", "`a.b` . c"),
            ("`a", "`a`"),
            ("'x\\'y' z", "? z"),
            ("\"x'y\" z", "? z"),
            ("'x", "?"),
            ("a_1$ b,c", "a_1$ b ? c"),
            ("ação.é", "ação . é"),
            ("\t a\r\n", "a"),
        ] {
            assert_eq!(words(text).join(" "), want, "{text:?}");
        }
    }

    #[test]
    fn names_are_qualified_in_the_default_schema() {
        assert_eq!(
            names(&tokens("a.b c.d e IF f"), "s"),
            ["a.b", "c.d", "s.e", "s.f"]
        );
        assert_eq!(names(&tokens("a . b"), "s"), ["a.b"]);
    }

    #[test]
    fn quoted_names_keep_their_backticks_and_dots() {
        let t: HashSet<String> = ["a.b`c".to_string(), "x.table".to_string()].into();
        assert_eq!(effects("a", "DROP TABLE `b``c`", &t).len(), 1);
        assert_eq!(effects("x", "DROP TABLE `table`", &t).len(), 1);
        assert_eq!(effects("x", "DROP TABLE `x.table`", &t).len(), 0);
    }
}
