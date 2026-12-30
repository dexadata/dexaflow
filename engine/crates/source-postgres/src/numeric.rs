//! `numeric` in the binary format, turned into the unscaled integer of an
//! Arrow decimal.
//!
//! Postgres sends a `numeric` as base 10000 digits with a weight (the power
//! of 10000 of the first digit), a sign word and a display scale. The decoder
//! folds the digits into one integer, then moves the decimal point to the
//! column's scale. It never rounds: a value with more fractional digits than
//! the scale, more digits than the precision, or a special value (NaN, the
//! infinities) is an error that names the problem. A column constrained to
//! `numeric(p,s)` only holds values that fit, so these errors mean a cast or
//! a domain the plan did not see.
//!
//! Cost: O(digits) multiply and add on a 128 or 256 bit integer per value, no
//! allocation.

use arrow_buffer::i256;
use std::fmt::Write as _;

const SIGN_POSITIVE: u16 = 0x0000;
const SIGN_NEGATIVE: u16 = 0x4000;
const SIGN_NAN: u16 = 0xC000;
const SIGN_PLUS_INFINITY: u16 = 0xD000;
const SIGN_MINUS_INFINITY: u16 = 0xF000;
const NBASE: i64 = 10_000;

/// The integer arithmetic a decimal width needs.
pub(crate) trait Unscaled: Copy + PartialOrd {
    /// Zero.
    const ZERO: Self;
    /// Converts a small number.
    fn from_i64(v: i64) -> Self;
    /// `self * rhs`, or `None` on overflow.
    fn mul(self, rhs: Self) -> Option<Self>;
    /// `self + rhs`, or `None` on overflow.
    fn add(self, rhs: Self) -> Option<Self>;
    /// `-self`, or `None` on overflow.
    fn neg(self) -> Option<Self>;
    /// `(self / 10, self % 10)` for a non negative value.
    fn div_rem_10(self) -> (Self, i64);
    /// `10^exp`, or `None` on overflow.
    fn pow10(exp: u32) -> Option<Self>;
}

impl Unscaled for i128 {
    const ZERO: Self = 0;
    fn from_i64(v: i64) -> Self {
        Self::from(v)
    }
    fn mul(self, rhs: Self) -> Option<Self> {
        self.checked_mul(rhs)
    }
    fn add(self, rhs: Self) -> Option<Self> {
        self.checked_add(rhs)
    }
    fn neg(self) -> Option<Self> {
        self.checked_neg()
    }
    fn div_rem_10(self) -> (Self, i64) {
        // The remainder of a non negative value is 0..=9.
        let rem = i64::try_from(self % 10).unwrap_or(0);
        (self / 10, rem)
    }
    fn pow10(exp: u32) -> Option<Self> {
        10i128.checked_pow(exp)
    }
}

impl Unscaled for i256 {
    const ZERO: Self = i256::ZERO;
    fn from_i64(v: i64) -> Self {
        i256::from_i128(i128::from(v))
    }
    fn mul(self, rhs: Self) -> Option<Self> {
        self.checked_mul(rhs)
    }
    fn add(self, rhs: Self) -> Option<Self> {
        self.checked_add(rhs)
    }
    fn neg(self) -> Option<Self> {
        self.checked_neg()
    }
    fn div_rem_10(self) -> (Self, i64) {
        let ten = i256::from_i128(10);
        match self.checked_div_rem(ten) {
            Some((q, r)) => (q, r.as_i128().try_into().unwrap_or(0)),
            None => (self, 0),
        }
    }
    fn pow10(exp: u32) -> Option<Self> {
        i256::from_i128(10).checked_pow(exp)
    }
}

/// Decodes one binary `numeric` into the unscaled integer of a decimal with
/// the given precision and scale.
///
/// The error is a sentence for the user, without the column name, which the
/// caller adds.
pub(crate) fn decode<T: Unscaled>(raw: &[u8], precision: u8, scale: i8) -> Result<T, String> {
    if raw.len() < 8 {
        return Err(format!("numeric value of {} bytes is truncated", raw.len()));
    }
    let ndigits = u16::from_be_bytes([raw[0], raw[1]]);
    let weight = i16::from_be_bytes([raw[2], raw[3]]);
    let sign = u16::from_be_bytes([raw[4], raw[5]]);
    let expected = 8 + 2 * usize::from(ndigits);
    if raw.len() != expected {
        return Err(format!(
            "numeric value of {} bytes, its header says {expected}",
            raw.len()
        ));
    }
    let negative = match sign {
        SIGN_POSITIVE => false,
        SIGN_NEGATIVE => true,
        SIGN_NAN => return Err("numeric NaN has no decimal value; cast to float8 or text".into()),
        SIGN_PLUS_INFINITY | SIGN_MINUS_INFINITY => {
            return Err("numeric infinity has no decimal value; cast to float8 or text".into());
        }
        other => return Err(format!("numeric sign word {other:#06x} is unknown")),
    };

    let exp10 = 4 * (i32::from(weight) - i32::from(ndigits) + 1) + i32::from(scale);
    if ndigits <= SMALL_DIGITS
        && let Some(n) = small(&raw[8..], exp10, precision, scale)?
    {
        return Ok(T::from_i64(if negative { -n } else { n }));
    }
    wide(&raw[8..], exp10, negative, precision, scale)
}

/// Folds the base 10000 digits into one integer `n` in `T`; the value is
/// n * 10^exp10.
fn wide<T: Unscaled>(
    digits: &[u8],
    mut exp10: i32,
    negative: bool,
    precision: u8,
    scale: i8,
) -> Result<T, String> {
    let base = T::from_i64(NBASE);
    let mut n = T::ZERO;
    let (pairs, _) = digits.as_chunks::<2>();
    for chunk in pairs {
        let digit = i16::from_be_bytes([chunk[0], chunk[1]]);
        if !(0..10_000).contains(&digit) {
            return Err(format!("numeric digit {digit} is out of range"));
        }
        n = n
            .mul(base)
            .and_then(|v| v.add(T::from_i64(i64::from(digit))))
            .ok_or_else(|| too_many_digits(precision))?;
    }

    // Fractional digits beyond the scale must all be zeros.
    while exp10 < 0 {
        let (q, r) = n.div_rem_10();
        if r != 0 {
            return Err(format!(
                "numeric value has more fractional digits than the scale {scale}"
            ));
        }
        n = q;
        exp10 += 1;
    }
    if n > T::ZERO {
        let factor = u32::try_from(exp10)
            .ok()
            .and_then(T::pow10)
            .ok_or_else(|| too_many_digits(precision))?;
        n = n.mul(factor).ok_or_else(|| too_many_digits(precision))?;
    }
    let limit = T::pow10(u32::from(precision)).ok_or_else(|| too_many_digits(precision))?;
    if n >= limit {
        return Err(too_many_digits(precision));
    }
    if negative {
        n = n.neg().ok_or_else(|| too_many_digits(precision))?;
    }
    Ok(n)
}

/// Base 10000 digits whose folded value always fits an `i64`: 16 decimal
/// digits. Most values of a column have this many or fewer.
const SMALL_DIGITS: u16 = 4;

/// The same steps as [`decode`] in `i64` arithmetic, which the compiler
/// turns into multiplications where the wide types call a division routine.
/// `None` when the scaled value leaves `i64`: the caller then takes the wide
/// path, which reaches the same result or error.
fn small(digits: &[u8], mut exp10: i32, precision: u8, scale: i8) -> Result<Option<i64>, String> {
    let mut n = 0i64;
    let (pairs, _) = digits.as_chunks::<2>();
    for chunk in pairs {
        let digit = i16::from_be_bytes([chunk[0], chunk[1]]);
        if !(0..10_000).contains(&digit) {
            return Err(format!("numeric digit {digit} is out of range"));
        }
        n = n * NBASE + i64::from(digit);
    }
    while exp10 < 0 {
        if n % 10 != 0 {
            return Err(format!(
                "numeric value has more fractional digits than the scale {scale}"
            ));
        }
        n /= 10;
        exp10 += 1;
    }
    let Some(n) = u32::try_from(exp10)
        .ok()
        .and_then(|e| 10i64.checked_pow(e))
        .and_then(|f| n.checked_mul(f))
    else {
        return Ok(None);
    };
    match 10i64.checked_pow(u32::from(precision)) {
        Some(limit) if n >= limit => Err(too_many_digits(precision)),
        _ => Ok(Some(n)),
    }
}

fn too_many_digits(precision: u8) -> String {
    format!("numeric value has more than the {precision} digits of the column")
}

/// The text Postgres prints for the binary numeric `raw`, for a value a
/// decimal column cannot hold (ADR 0128 item 6): `NaN`, `Infinity`,
/// `-Infinity`, or the digits with the value's display scale. `None` when
/// `raw` is malformed.
pub(crate) fn to_text(raw: &[u8]) -> Option<String> {
    let word = |i: usize| raw.get(i..i + 2).map(|b| u16::from_be_bytes([b[0], b[1]]));
    let ndigits = usize::from(word(0)?);
    let weight = i32::from(word(2)?.cast_signed());
    let sign = word(4)?;
    let dscale = usize::from(word(6)?);
    if raw.len() != 8 + 2 * ndigits {
        return None;
    }
    let negative = match sign {
        SIGN_POSITIVE => false,
        SIGN_NEGATIVE => true,
        SIGN_NAN => return Some("NaN".into()),
        SIGN_PLUS_INFINITY => return Some("Infinity".into()),
        SIGN_MINUS_INFINITY => return Some("-Infinity".into()),
        _ => return None,
    };
    // Digits past the last one stored are zero: the length check above
    // makes `word` answer `None` there.
    let digit = |k: i32| -> u16 {
        usize::try_from(k)
            .ok()
            .and_then(|k| word(8 + 2 * k))
            .unwrap_or(0)
    };
    // Base 10000 digit k stands for 10000^(weight - k).
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if weight < 0 {
        out.push('0');
    } else {
        for k in 0..=weight {
            let d = digit(k);
            if k == 0 {
                out.push_str(&d.to_string());
            } else {
                let _ = write!(out, "{d:04}");
            }
        }
    }
    if dscale > 0 {
        out.push('.');
        let mut frac = String::new();
        for k in (weight + 1..).take(dscale.div_ceil(4)) {
            let _ = write!(frac, "{:04}", digit(k));
        }
        frac.truncate(dscale);
        out.push_str(&frac);
    }
    Some(out)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Encodes a decimal string the way Postgres `numeric_send` does.
    pub(crate) fn encode(text: &str) -> Vec<u8> {
        let (negative, digits) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text),
        };
        let (int_part, frac_part) = digits.split_once('.').unwrap_or((digits, ""));
        let dscale = u16::try_from(frac_part.len()).unwrap();
        // Pad the integer part on the left and the fraction on the right to
        // whole groups of four.
        let int_pad = (4 - int_part.len() % 4) % 4;
        let frac_pad = (4 - frac_part.len() % 4) % 4;
        let int_s = format!("{}{int_part}", "0".repeat(int_pad));
        let frac_s = format!("{frac_part}{}", "0".repeat(frac_pad));
        let mut groups: Vec<i16> = int_s
            .as_bytes()
            .chunks(4)
            .chain(frac_s.as_bytes().chunks(4))
            .map(|c| std::str::from_utf8(c).unwrap().parse().unwrap())
            .collect();
        let mut weight = i16::try_from(int_s.len() / 4).unwrap() - 1;
        while groups.first() == Some(&0) {
            groups.remove(0);
            weight -= 1;
        }
        while groups.last() == Some(&0) {
            groups.pop();
        }
        if groups.is_empty() {
            weight = 0;
        }
        let mut out = Vec::new();
        out.extend_from_slice(&u16::try_from(groups.len()).unwrap().to_be_bytes());
        out.extend_from_slice(&weight.to_be_bytes());
        let sign = if negative && !groups.is_empty() {
            SIGN_NEGATIVE
        } else {
            SIGN_POSITIVE
        };
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&dscale.to_be_bytes());
        for g in groups {
            out.extend_from_slice(&g.to_be_bytes());
        }
        out
    }

    #[test]
    fn to_text_prints_what_postgres_prints() {
        for t in [
            "0",
            "7",
            "1.5",
            "0.5",
            "0.00001",
            "-12345.6789",
            "10000",
            "123456789012345678901234567890123456789012.12",
            "-0.10",
            "2.000",
        ] {
            assert_eq!(to_text(&encode(t)).as_deref(), Some(t), "{t}");
        }
        assert_eq!(to_text(&special(SIGN_NAN)).as_deref(), Some("NaN"));
        assert_eq!(
            to_text(&special(SIGN_PLUS_INFINITY)).as_deref(),
            Some("Infinity")
        );
        assert_eq!(
            to_text(&special(SIGN_MINUS_INFINITY)).as_deref(),
            Some("-Infinity")
        );
        assert_eq!(to_text(&special(0x1234)), None);
        assert_eq!(
            to_text(&[0, 1, 0, 0, 0, 0, 0, 0]),
            None,
            "a digit is missing"
        );
        assert_eq!(to_text(&[0, 0]), None);
    }

    fn special(sign: u16) -> Vec<u8> {
        let mut out = vec![0, 0, 0, 0];
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&[0, 0]);
        out
    }

    #[test]
    fn decodes_values_at_the_column_scale() {
        let cases: &[(&str, u8, i8, i128)] = &[
            ("0", 10, 2, 0),
            ("0.00", 10, 2, 0),
            ("1", 10, 0, 1),
            ("12345.67", 10, 2, 1_234_567),
            ("-12345.67", 10, 2, -1_234_567),
            ("0.01", 10, 2, 1),
            ("10000", 10, 2, 1_000_000),
            ("123456789.5", 12, 3, 123_456_789_500),
            ("0.0001", 10, 4, 1),
            ("99999999.99", 10, 2, 9_999_999_999),
            (
                "99999999999999999999999999999999999999",
                38,
                0,
                99_999_999_999_999_999_999_999_999_999_999_999_999,
            ),
            ("-0.00000000000000000000000000000000000001", 38, 38, -1),
            ("1.10", 10, 1, 11),
        ];
        for (text, p, s, want) in cases {
            let got: i128 = decode(&encode(text), *p, *s).unwrap_or_else(|e| panic!("{text}: {e}"));
            assert_eq!(got, *want, "{text} as numeric({p},{s})");
        }
    }

    #[test]
    fn decodes_into_256_bits_past_38_digits() {
        let text = "1234567890123456789012345678901234567890.123456";
        let got: i256 = decode(&encode(text), 50, 6).unwrap();
        let want = i256::from_string("1234567890123456789012345678901234567890123456").unwrap();
        assert_eq!(got, want);
        let neg: i256 = decode(&encode(&format!("-{text}")), 50, 6).unwrap();
        assert_eq!(neg, want.checked_neg().unwrap());
        let max = "9".repeat(76);
        let got: i256 = decode(&encode(&max), 76, 0).unwrap();
        assert_eq!(got, i256::from_string(&max).unwrap());
    }

    #[test]
    fn refuses_what_does_not_fit_instead_of_rounding() {
        let e = decode::<i128>(&encode("1.005"), 10, 2).unwrap_err();
        assert!(e.contains("fractional digits"), "{e}");
        let e = decode::<i128>(&encode("12345.6"), 5, 1).unwrap_err();
        assert!(e.contains("more than the 5 digits"), "{e}");
        let e = decode::<i128>(&encode("1".repeat(40).as_str()), 38, 0).unwrap_err();
        assert!(e.contains("more than the 38 digits"), "{e}");
        let e = decode::<i128>(&encode("1"), 38, 38).unwrap_err();
        assert!(e.contains("more than the 38 digits"), "{e}");
        // Exactly the limit does not fit: 10^p needs p + 1 digits.
        let e = decode::<i128>(&encode("100"), 2, 0).unwrap_err();
        assert!(e.contains("more than the 2 digits"), "{e}");
        assert_eq!(decode::<i128>(&encode("99"), 2, 0), Ok(99));
        // Zero fits every scale, even one whose power of ten overflows.
        assert_eq!(decode::<i128>(&encode("0"), 38, 38), Ok(0));
        assert_eq!(wide::<i128>(&[], 42, false, 38, 38), Ok(0));
        // Up to 16 digits the i64 path answers alone.
        let raw = encode("12345678.9");
        assert_eq!(
            small(&raw[8..], 4 * (1 - 3 + 1) + 2, 10, 2),
            Ok(Some(1_234_567_890))
        );
    }

    #[test]
    fn refuses_special_values_and_malformed_input() {
        let e = decode::<i128>(&special(SIGN_NAN), 10, 2).unwrap_err();
        assert!(e.contains("NaN"), "{e}");
        for sign in [SIGN_PLUS_INFINITY, SIGN_MINUS_INFINITY] {
            let e = decode::<i128>(&special(sign), 10, 2).unwrap_err();
            assert!(e.contains("infinity"), "{e}");
        }
        let e = decode::<i128>(&special(0x1234), 10, 2).unwrap_err();
        assert!(e.contains("0x1234"), "{e}");
        let e = decode::<i128>(&[0, 1, 0], 10, 2).unwrap_err();
        assert!(e.contains("truncated"), "{e}");
        let mut short = encode("12345");
        short.pop();
        let e = decode::<i128>(&short, 10, 2).unwrap_err();
        assert!(e.contains("header says"), "{e}");
        let mut bad = encode("1");
        let n = bad.len();
        bad[n - 2..].copy_from_slice(&10_000i16.to_be_bytes());
        let e = decode::<i128>(&bad, 10, 2).unwrap_err();
        assert!(e.contains("out of range"), "{e}");
        let mut bad = encode("1");
        bad[n - 2..].copy_from_slice(&(-1i16).to_be_bytes());
        assert!(decode::<i128>(&bad, 10, 2).is_err());
    }

    #[test]
    fn the_test_encoder_matches_postgres_for_known_values() {
        // numeric_send of 12345.67: 3 groups (1, 2345, 6700), weight 1,
        // positive, dscale 2.
        assert_eq!(
            encode("12345.67"),
            vec![0, 3, 0, 1, 0, 0, 0, 2, 0, 1, 0x09, 0x29, 0x1a, 0x2c]
        );
        // Zero has no digits.
        assert_eq!(encode("0.00"), vec![0, 0, 0, 0, 0, 0, 0, 2]);
    }

    #[test]
    fn the_i64_path_agrees_with_the_wide_path() {
        // Every value of up to 4 base 10000 digits takes the i64 path; the
        // wide path must give the same value or the same error.
        let mut seen = 0;
        for text in [
            "0",
            "1",
            "-1",
            "9",
            "10",
            "99.99",
            "-0.5",
            "0.0001",
            "1.10",
            "12345678.9",
            "9999999999999999",
            "-9999999999999999",
            "922337203685.4775807",
            "0.000000000000001",
            "1234567890123456",
            "100000000",
            "0.12345",
        ] {
            let raw = encode(text);
            let exp = |s: i8| {
                let ndigits = i32::from(u16::from_be_bytes([raw[0], raw[1]]));
                let weight = i32::from(i16::from_be_bytes([raw[2], raw[3]]));
                4 * (weight - ndigits + 1) + i32::from(s)
            };
            let negative = text.starts_with('-');
            for p in [1u8, 2, 4, 9, 16, 18, 19, 20, 38] {
                for s in [0i8, 1, 2, 4, 6, 15, 18] {
                    if i16::from(s) > i16::from(p) {
                        continue;
                    }
                    let fast: Result<i128, String> = decode(&raw, p, s);
                    let slow: Result<i128, String> = wide(&raw[8..], exp(s), negative, p, s);
                    assert_eq!(fast, slow, "{text} ({p},{s})");
                    seen += 1;
                }
            }
        }
        assert!(seen > 500, "{seen}");
    }

    #[test]
    fn i256_digit_split_is_exact() {
        let v = i256::from_i128(1234);
        assert_eq!(v.div_rem_10(), (i256::from_i128(123), 4));
        assert_eq!(1234i128.div_rem_10(), (123, 4));
        assert_eq!(<i256 as Unscaled>::pow10(2), Some(i256::from_i128(100)));
        assert_eq!(<i128 as Unscaled>::pow10(39), None);
        assert_eq!(<i256 as Unscaled>::pow10(77), None);
    }
}
