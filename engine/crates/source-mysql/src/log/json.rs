//! JSON values of the binlog, printed as the server prints them.
//!
//! The binlog carries a `json` column in MySQL's binary JSON format; the
//! scheduled read gets the text the server prints. Both paths must give
//! the same text for the same value, so this module prints the binary
//! form the way the server does: keys in storage order (the server sorts
//! them by length, then bytes), `": "` and `", "` separators, the
//! server's escapes, doubles in shortest round trip form with the
//! server's choice between positional and exponent notation, and the
//! opaque scalars (decimal, date, time, datetime, other bytes) as the
//! server writes them.

use std::fmt::Write as _;

use mysql_common::binlog::jsonb::{self, JsonDom, JsonNumber, JsonScalar, OpaqueValue};
use mysql_common::constants::ColumnType;

/// Prints `value` as `SELECT json_column` returns it.
///
/// # Errors
///
/// The reason, when the binary value does not parse.
pub(crate) fn to_text(value: &jsonb::Value<'_>) -> Result<String, String> {
    let mut out = String::new();
    write_value(&mut out, value)?;
    Ok(out)
}

fn write_value(out: &mut String, value: &jsonb::Value<'_>) -> Result<(), String> {
    use jsonb::Value as V;
    match value {
        V::Null => out.push_str("null"),
        V::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        V::I16(x) => push(out, x),
        V::U16(x) => push(out, x),
        V::I32(x) => push(out, x),
        V::U32(x) => push(out, x),
        V::I64(x) => push(out, x),
        V::U64(x) => push(out, x),
        V::F64(x) => out.push_str(&double(*x)),
        V::String(s) => write_string(out, s.str_raw())?,
        V::SmallArray(a) => {
            out.push('[');
            for (i, e) in a.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_value(out, &e.map_err(|e| e.to_string())?)?;
            }
            out.push(']');
        }
        V::LargeArray(a) => {
            out.push('[');
            for (i, e) in a.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_value(out, &e.map_err(|e| e.to_string())?)?;
            }
            out.push(']');
        }
        V::SmallObject(o) => {
            out.push('{');
            for (i, kv) in o.iter().enumerate() {
                let (k, v) = kv.map_err(|e| e.to_string())?;
                if i > 0 {
                    out.push_str(", ");
                }
                write_string(out, k.value_raw())?;
                out.push_str(": ");
                write_value(out, &v)?;
            }
            out.push('}');
        }
        V::LargeObject(o) => {
            out.push('{');
            for (i, kv) in o.iter().enumerate() {
                let (k, v) = kv.map_err(|e| e.to_string())?;
                if i > 0 {
                    out.push_str(", ");
                }
                write_string(out, k.value_raw())?;
                out.push_str(": ");
                write_value(out, &v)?;
            }
            out.push('}');
        }
        V::Opaque(o) => write_opaque(out, o)?,
    }
    Ok(())
}

fn push(out: &mut String, x: impl std::fmt::Display) {
    let _ = write!(out, "{x}");
}

/// The server's escapes: `\"`, `\\`, `\b`, `\f`, `\n`, `\r`, `\t`, other
/// control characters as `\u00xx`; everything else as is.
fn write_string(out: &mut String, raw: &[u8]) -> Result<(), String> {
    let s = std::str::from_utf8(raw).map_err(|e| format!("a JSON string is not UTF-8: {e}"))?;
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if u32::from(c) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    Ok(())
}

/// A double as the server prints it: the shortest digits that read back
/// to the same value; positional when the decimal exponent is from -15 to
/// 14, with `.0` after an integer; otherwise `<digits>e<exponent>`.
pub(crate) fn double(x: f64) -> String {
    if x == 0.0 {
        return if x.is_sign_negative() { "-0.0" } else { "0.0" }.to_owned();
    }
    // Rust prints the shortest round trip digits, as `d.ddde-7`.
    let sci = format!("{x:e}");
    let (mantissa, exp) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    if !(-15..15).contains(&exp) {
        return sci;
    }
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(m) => ("-", m),
        None => ("", mantissa),
    };
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let mut out = String::from(sign);
    if exp < 0 {
        out.push_str("0.");
        for _ in 0..(-exp - 1) {
            out.push('0');
        }
        out.push_str(&digits);
    } else {
        let int_len = usize::try_from(exp).unwrap_or(0) + 1;
        if digits.len() <= int_len {
            out.push_str(&digits);
            for _ in digits.len()..int_len {
                out.push('0');
            }
            out.push_str(".0");
        } else {
            out.push_str(&digits[..int_len]);
            out.push('.');
            out.push_str(&digits[int_len..]);
        }
    }
    out
}

/// Opaque scalars: a decimal as a number with its scale, a date, time or
/// datetime as a string (times and datetimes with six fraction digits),
/// anything else as `"base64:type<N>:<base64>"`.
fn write_opaque(out: &mut String, o: &OpaqueValue<'_>) -> Result<(), String> {
    let t = o.value_type();
    match t {
        ColumnType::MYSQL_TYPE_NEWDECIMAL
        | ColumnType::MYSQL_TYPE_DATE
        | ColumnType::MYSQL_TYPE_TIME
        | ColumnType::MYSQL_TYPE_DATETIME
        | ColumnType::MYSQL_TYPE_TIMESTAMP => {
            let dom = jsonb::Value::Opaque(o.clone())
                .parse()
                .map_err(|e| format!("an opaque JSON value does not parse: {e}"))?;
            match dom {
                JsonDom::Scalar(JsonScalar::Number(JsonNumber::Decimal(d))) => {
                    push(out, d);
                }
                JsonDom::Scalar(JsonScalar::DateTime(time)) => {
                    if t == ColumnType::MYSQL_TYPE_DATE {
                        let _ = write!(out, "\"{time}\"");
                    } else {
                        let _ = write!(out, "\"{time:.6}\"");
                    }
                }
                other => return Err(format!("an opaque JSON value parsed as {other:?}")),
            }
        }
        _ => {
            let _ = write!(out, "\"base64:type{}:{}\"", t as u8, base64(o.data_raw()));
        }
    }
    Ok(())
}

fn base64(bytes: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for (i, shift) in [18, 12, 6, 0].into_iter().enumerate() {
            if i <= chunk.len() {
                out.push(char::from(A[((n >> shift) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doubles_print_as_the_server_prints_them() {
        // Each pair was read from MySQL 8.4.13: CAST('[...]' AS JSON).
        for (x, want) in [
            (3.0, "3.0"),
            (100.0, "100.0"),
            (0.1, "0.1"),
            (1e300, "1e300"),
            (1.5e-7, "0.00000015"),
            (1.234_567_890_123_456_6e29, "1.2345678901234566e29"),
            (-0.0, "-0.0"),
            (2.5e15, "2.5e15"),
            (1e16, "1e16"),
            (12_345_678.9, "12345678.9"),
            (123_456_789_012_345.0, "123456789012345.0"),
            (1_234_567_890_123_456.0, "1.234567890123456e15"),
            (-123_456_789_012_345.0, "-123456789012345.0"),
            (1e-15, "0.000000000000001"),
            (1e-16, "1e-16"),
            (1.234_567_890_1e-10, "0.00000000012345678901"),
            (5e-324, "5e-324"),
            (1e14, "100000000000000.0"),
            (-1e15, "-1e15"),
            (0.123_456_789_012_345_68, "0.12345678901234568"),
            (
                1.234_567_890_123_456_8e-14,
                "0.000000000000012345678901234568",
            ),
        ] {
            assert_eq!(double(x), want, "{x:e}");
        }
    }

    #[test]
    fn strings_use_the_server_escapes() {
        let mut out = String::new();
        write_string(
            &mut out,
            "q\"b\\s/\n\t\r\u{8}\u{c}\u{1}\u{1f}\u{7f}é😀".as_bytes(),
        )
        .unwrap();
        assert_eq!(
            out,
            "\"q\\\"b\\\\s/\\n\\t\\r\\b\\f\\u0001\\u001f\u{7f}é😀\""
        );
    }

    #[test]
    fn opaque_bytes_are_base64_with_their_type() {
        assert_eq!(base64(&[1, 2]), "AQI=");
        assert_eq!(base64(b"abc"), "YWJj");
        assert_eq!(base64(b"abcd"), "YWJjZA==");
        assert_eq!(base64(b""), "");
    }
}
