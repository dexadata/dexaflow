//! Which captured table a statement of the binlog removes rows of.
//!
//! The reader takes every shape from the table maps and never from DDL
//! (rule R3). But some statements remove rows and log no row events for
//! them: `DROP TABLE`, `TRUNCATE`, `RENAME TABLE` (the rows leave under the
//! old name), `DROP DATABASE`, and the `ALTER TABLE` forms that drop,
//! truncate or exchange partitions, discard or import a tablespace or
//! rename the table. A capture that went on past one of them would keep rows the
//! source no longer has. This module reads such a statement only for the
//! names it touches, and errs on the side of naming a table: a false match
//! stops a stream, a missed one loses deletes.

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
    let mut i = 0;
    while i < tokens.len() {
        let Token::Word { text, .. } = &tokens[i] else {
            i += 1;
            continue;
        };
        if tokens[i]
            .keyword()
            .is_some_and(|k| NOT_NAMES.contains(&k.as_str()))
        {
            i += 1;
            continue;
        }
        if tokens.get(i + 1) == Some(&Token::Dot)
            && let Some(Token::Word { text: table, .. }) = tokens.get(i + 2)
        {
            out.push(format!("{text}.{table}"));
            i += 3;
        } else {
            out.push(format!("{schema}.{text}"));
            i += 1;
        }
    }
    out
}

fn captured<'a>(name: &str, tables: &'a HashSet<String>) -> Option<&'a String> {
    tables.iter().find(|t| t.eq_ignore_ascii_case(name))
}

/// The captured table whose rows `text`, run in the default schema
/// `schema`, removes without row events; `None` when it removes none.
#[must_use]
pub(crate) fn removes(schema: &str, text: &str, tables: &HashSet<String>) -> Option<String> {
    let t = tokens(text);
    let first = t.first()?.keyword()?;
    let hit = |names: Vec<String>| names.iter().find_map(|n| captured(n, tables)).cloned();
    match first.as_str() {
        "DROP" => {
            let what = t.iter().skip(1).find(|x| !x.is("TEMPORARY"))?.keyword()?;
            match what.as_str() {
                "TABLE" | "TABLES" => hit(names(&t[1..], schema)),
                "DATABASE" | "SCHEMA" => {
                    let db = t[2..]
                        .iter()
                        .filter(|x| !x.is("IF") && !x.is("EXISTS"))
                        .find_map(|x| match x {
                            Token::Word { text, .. } => Some(text.clone()),
                            _ => None,
                        })?;
                    let prefix = format!("{db}.");
                    tables
                        .iter()
                        .find(|t| {
                            t.get(..prefix.len())
                                .is_some_and(|p| p.eq_ignore_ascii_case(&prefix))
                        })
                        .cloned()
                }
                _ => None,
            }
        }
        "TRUNCATE" | "RENAME" => {
            if first == "RENAME" && !t.get(1).is_some_and(|x| x.is("TABLE") || x.is("TABLES")) {
                return None;
            }
            hit(names(&t[1..], schema))
        }
        "ALTER" => {
            let at = t.iter().position(|x| x.is("TABLE"))?;
            let table = names(&t[at..], schema).into_iter().next()?;
            let captured_name = captured(&table, tables)?.clone();
            let removes = t.windows(2).any(|w| {
                let (a, b) = (&w[0], &w[1]);
                let partition =
                    (a.is("DROP") || a.is("TRUNCATE") || a.is("EXCHANGE")) && b.is("PARTITION");
                // Discarding or importing a tablespace changes rows with
                // no row events too.
                let tablespace = (a.is("DISCARD") || a.is("IMPORT"))
                    && (b.is("TABLESPACE") || b.is("PARTITION"));
                let rename = a.is("RENAME") && !(b.is("COLUMN") || b.is("INDEX") || b.is("KEY"));
                partition || tablespace || rename
            });
            removes.then_some(captured_name)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set() -> HashSet<String> {
        ["app.orders".to_string(), "app.Users".to_string()].into()
    }

    fn check(schema: &str, sql: &str) -> Option<String> {
        removes(schema, sql, &set())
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
        assert!(removes("a", "DROP TABLE `b``c`", &t).is_some());
        assert!(removes("x", "DROP TABLE `table`", &t).is_some());
        assert!(removes("x", "DROP TABLE `x.table`", &t).is_none());
    }
}
