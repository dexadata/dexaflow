//! The `bash` subcommand: a Bash task run by the engine instead of the Python
//! runtime (issue #2943, ADR 0126). It is a pilot behind an agent flag that is
//! off by default.
//!
//! The agent hands the engine the task's command, as it hands it to `bash -c`
//! today. The engine decides what runs, then replaces itself with that program,
//! so the signals, the grace period, the output streams and the exit code the
//! agent sees are the program's own, exactly as on the current path:
//!
//! - A command with no template markers (`{{` or `{%`, the agent's own test)
//!   runs as `bash -c <command>`.
//! - A templated command is rendered natively when every part of it is in the
//!   subset this module renders byte for byte like the Python runtime. It then
//!   runs as `bash -c <rendered>`.
//! - Anything else runs the fallback the agent passed, which is the Python
//!   runtime's own `--bash` mode. The engine never guesses: a construct it does
//!   not render exactly is a fallback, not an approximation.
//!
//! # The native subset
//!
//! An expression is `{{ name }}` or `{{ params.key.key }}`, with optional
//! spaces, where `name` is one of `ds`, `ds_nodash`, `ts`, `ts_nodash`,
//! `ts_nodash_with_tz` and `run_id`, and a `params` leaf is a string or an
//! integer. Statements, comments, filters, operators, whitespace control,
//! other names and any value of another type fall back. Every value is shell
//! quoted the way the Python runtime quotes it (`shlex.quote`, issue #489).
//!
//! # Cost
//!
//! Rendering is one forward scan of the command: O(n) time in the command
//! length and one output string of about the same size. `params` is decoded
//! once into a JSON tree; a lookup walks one map per path segment.

use std::ffi::{OsStr, OsString};
use std::fmt;

/// The lifecycle line the Python runtime prints when it rendered a command,
/// kept identical so a log reads the same on both paths.
pub const RENDERED_NOTICE: &str = "[dexaflow] rendered bash command from the run context";

/// Why a templated command is not rendered natively.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsupported(pub String);

impl fmt::Display for Unsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

fn unsupported(reason: impl Into<String>) -> Unsupported {
    Unsupported(reason.into())
}

/// The arguments of `dexaflow-engine bash`. They are kept as the operating
/// system gave them: the agent's command is UTF-8 (it comes from a protobuf
/// string), but a command run by hand may be any bytes, and `bash -c` runs
/// those too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Args {
    /// The task's command, as the agent would pass it to `bash -c`.
    pub command: OsString,
    /// The program and arguments to run when the command is not rendered
    /// natively; empty when the agent passed none.
    pub fallback: Vec<OsString>,
}

/// The flag that starts the fallback program in the argument list.
pub const FALLBACK_FLAG: &str = "--fallback";

/// Parses the arguments after `bash`: `<command> [--fallback <program> <arg>...]`.
///
/// # Errors
///
/// Returns a usage message when the command is missing or empty, when an
/// unknown argument follows it, or when `--fallback` names no program.
pub fn parse_args<S: AsRef<OsStr>>(args: &[S]) -> Result<Args, String> {
    let Some((command, rest)) = args.split_first() else {
        return Err("bash requires a command".to_owned());
    };
    let command = command.as_ref();
    if command.is_empty() {
        return Err("bash requires a command".to_owned());
    }
    let fallback = match rest.split_first() {
        None => Vec::new(),
        Some((flag, program)) if flag.as_ref() == FALLBACK_FLAG => {
            if program.is_empty() {
                return Err("--fallback requires a program".to_owned());
            }
            program.iter().map(|s| s.as_ref().to_owned()).collect()
        }
        Some((other, _)) => {
            return Err(format!(
                "unknown argument: {}",
                other.as_ref().to_string_lossy()
            ));
        }
    };
    Ok(Args {
        command: command.to_owned(),
        fallback,
    })
}

/// What the engine does with a Bash task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan {
    /// Print `notice` (when set) on stdout, then replace the engine with `argv`.
    Exec {
        /// The program and its arguments.
        argv: Vec<OsString>,
        /// A lifecycle line for the task log.
        notice: Option<String>,
    },
    /// The command needs the Python runtime and the agent passed no fallback.
    Refuse(Unsupported),
}

/// Reports whether the command is templated, with the agent's own test
/// (`internal/agent/command.go`): it contains `{{` or `{%`.
#[must_use]
pub fn is_templated(command: &[u8]) -> bool {
    command
        .windows(2)
        .any(|pair| pair == b"{{" || pair == b"{%")
}

/// Decides what runs for `args` in the run context `ctx`.
#[must_use]
pub fn plan(args: &Args, ctx: &Context) -> Plan {
    let bash = |cmd: OsString| vec![OsString::from("bash"), OsString::from("-c"), cmd];
    if !is_templated(args.command.as_encoded_bytes()) {
        return Plan::Exec {
            argv: bash(args.command.clone()),
            notice: None,
        };
    }
    // The runtime renders any bytes; this renderer reads text only.
    let rendered = args
        .command
        .to_str()
        .ok_or_else(|| unsupported("a command that is not UTF-8"))
        .and_then(|text| render(text, ctx).map(|out| (out != text, out)));
    match rendered {
        Ok((changed, out)) => Plan::Exec {
            argv: bash(OsString::from(out)),
            notice: changed.then(|| RENDERED_NOTICE.to_owned()),
        },
        Err(why) if args.fallback.is_empty() => Plan::Refuse(why),
        Err(why) => Plan::Exec {
            argv: args.fallback.clone(),
            notice: Some(format!(
                "[dexaflow] the template runs on the Python runtime: {why}"
            )),
        },
    }
}

/// The run context a template reads, built from the variables the agent sets
/// for every task (`internal/agent/runner_env.go`).
#[derive(Debug, Clone, PartialEq)]
pub struct Context {
    ds: String,
    ts: String,
    run_id: String,
    logical: Option<LogicalDate>,
    params: Params,
}

#[derive(Debug, Clone, PartialEq)]
enum Params {
    Object(serde_json::Map<String, serde_json::Value>),
    /// The Python runtime may read this value differently (a JSON extension
    /// such as `NaN`, or a number past 64 bits), so no lookup is answered.
    Unreadable,
}

impl Context {
    /// Builds the context from an environment lookup, reading what the Python
    /// runtime reads: `LEOFLOW_DS`, `LEOFLOW_TS`, `LEOFLOW_RUN_ID` and
    /// `LEOFLOW_PARAMS`.
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Self {
        let ts = get("LEOFLOW_TS").unwrap_or_default();
        Self {
            ds: get("LEOFLOW_DS").unwrap_or_default(),
            logical: LogicalDate::parse(&ts),
            ts,
            run_id: get("LEOFLOW_RUN_ID").unwrap_or_default(),
            params: Params::decode(get("LEOFLOW_PARAMS").as_deref()),
        }
    }
}

impl Params {
    /// Mirrors the runtime's `_json_object`: unset, empty or not an object is
    /// an empty object. A text the JSON decoder here refuses is unreadable,
    /// because Python's decoder accepts more.
    fn decode(raw: Option<&str>) -> Self {
        let Some(raw) = raw.filter(|r| !r.is_empty()) else {
            return Self::Object(serde_json::Map::new());
        };
        match serde_json::from_str::<serde_json::Value>(raw) {
            Ok(serde_json::Value::Object(map)) => Self::Object(map),
            Ok(_) => Self::Object(serde_json::Map::new()),
            Err(_) => Self::Unreadable,
        }
    }
}

/// The logical date, kept as the digits the Python runtime formats from it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LogicalDate {
    /// `YYYYMMDD` in the date's own offset.
    date: String,
    /// `HHMMSS`.
    time: String,
    /// `+HHMM` for a zero or positive offset and `HHMM` for a negative one:
    /// the runtime removes every `-` and `:` from `isoformat()`.
    offset: String,
    /// The date as `datetime.isoformat()` writes it, which is what `ts` reads
    /// on Airflow (#3111): `YYYY-MM-DDTHH:MM:SS+HH:MM`, `+00:00` for `Z`.
    iso: String,
}

impl LogicalDate {
    /// Parses the RFC 3339 form the agent delivers (`YYYY-MM-DDTHH:MM:SS`
    /// followed by `Z` or `+HH:MM`). A fraction, a missing offset or any other
    /// shape is not parsed, so the keys derived from it fall back instead of
    /// risking a different rendering than `datetime.isoformat()`.
    fn parse(ts: &str) -> Option<Self> {
        let b = ts.as_bytes();
        if b.get(4) != Some(&b'-') || b.get(7) != Some(&b'-') {
            return None;
        }
        if b.get(10) != Some(&b'T') || b.get(13) != Some(&b':') || b.get(16) != Some(&b':') {
            return None;
        }
        let year = digits(b, 0, 4)?;
        let month = digits(b, 5, 2)?;
        let day = digits(b, 8, 2)?;
        let hour = digits(b, 11, 2)?;
        let minute = digits(b, 14, 2)?;
        let second = digits(b, 17, 2)?;
        if year == 0 || !(1..=12).contains(&month) || day == 0 || day > days_in(year, month) {
            return None;
        }
        if hour > 23 || minute > 59 || second > 59 {
            return None;
        }
        let (offset, iso_offset) = match b.get(19..)? {
            b"Z" => ("+0000".to_owned(), "+00:00".to_owned()),
            [sign @ (b'+' | b'-'), _, _, b':', _, _] => {
                let oh = digits(b, 20, 2)?;
                let om = digits(b, 23, 2)?;
                if oh > 23 || om > 59 {
                    return None;
                }
                // The runtime strips every "-" from isoformat(), the sign of a
                // negative offset included, and keeps "+". A zero offset is
                // "+00:00" whatever sign the input wrote.
                let positive = *sign == b'+' || (oh == 0 && om == 0);
                let sign = if positive { "+" } else { "" };
                let iso_sign = if positive { "+" } else { "-" };
                (
                    format!("{sign}{oh:02}{om:02}"),
                    format!("{iso_sign}{oh:02}:{om:02}"),
                )
            }
            _ => return None,
        };
        Some(Self {
            date: format!("{year:04}{month:02}{day:02}"),
            time: format!("{hour:02}{minute:02}{second:02}"),
            offset,
            iso: format!(
                "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}{iso_offset}"
            ),
        })
    }
}

fn digits(b: &[u8], at: usize, len: usize) -> Option<u32> {
    let s = b.get(at..at + len)?;
    s.iter().try_fold(0u32, |acc, &c| {
        c.is_ascii_digit().then(|| acc * 10 + u32::from(c - b'0'))
    })
}

fn days_in(year: u32, month: u32) -> u32 {
    match month {
        2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// The attributes a Python `dict` has: Jinja reads `params.items` as the
/// method, not the key, so such a key falls back.
const DICT_ATTRIBUTES: &[&str] = &[
    "clear",
    "copy",
    "fromkeys",
    "get",
    "items",
    "keys",
    "pop",
    "popitem",
    "setdefault",
    "update",
    "values",
];

/// Renders a templated command natively.
///
/// # Errors
///
/// Returns why the command is outside the native subset; nothing is rendered
/// partially.
pub fn render(template: &str, ctx: &Context) -> Result<String, Unsupported> {
    if template.contains("{%") {
        return Err(unsupported("a {% %} statement"));
    }
    if template.contains("{#") {
        return Err(unsupported("a {# #} comment"));
    }
    if template.contains('\r') {
        return Err(unsupported("a carriage return"));
    }
    // Jinja drops one newline at the very end of a template
    // (keep_trailing_newline is off by default).
    let source = template.strip_suffix('\n').unwrap_or(template);
    let mut out = String::with_capacity(source.len());
    let mut rest = source;
    while let Some(open) = rest.find("{{") {
        out.push_str(&rest[..open]);
        let after = &rest[open + 2..];
        let Some(close) = after.find("}}") else {
            return Err(unsupported("an unclosed {{ expression"));
        };
        let value = resolve(&after[..close], ctx)?;
        out.push_str(&shell_quote(&value));
        rest = &after[close + 2..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Resolves the inside of one `{{ }}` to the text Python's `str()` gives.
fn resolve(expr: &str, ctx: &Context) -> Result<String, Unsupported> {
    if expr.starts_with(['-', '+']) || expr.ends_with(['-', '+']) {
        return Err(unsupported("whitespace control"));
    }
    let path = expr.trim_matches([' ', '\t', '\n']);
    let mut segments = path.split('.');
    let head = segments.next().unwrap_or_default();
    if !path.split('.').all(is_identifier) {
        return Err(unsupported(format!("the expression {{{{ {path} }}}}")));
    }
    let derived = |pick: fn(&LogicalDate) -> String| {
        ctx.logical
            .as_ref()
            .map(pick)
            .ok_or_else(|| unsupported(format!("{head} without a logical date it can read")))
    };
    let value = match head {
        "ds" => ctx.ds.clone(),
        // An empty ts reads empty, as in the runtime; any other reads the
        // parsed date in isoformat(), and one the parse here refuses is left
        // to the runtime.
        "ts" if ctx.ts.is_empty() => String::new(),
        "ts" => derived(|d| d.iso.clone())?,
        "run_id" => ctx.run_id.clone(),
        "ds_nodash" => derived(|d| d.date.clone())?,
        "ts_nodash" => derived(|d| format!("{}T{}", d.date, d.time))?,
        "ts_nodash_with_tz" => derived(|d| format!("{}T{}{}", d.date, d.time, d.offset))?,
        "params" => return param(&mut segments, &ctx.params),
        other => return Err(unsupported(format!("the name {other}"))),
    };
    if let Some(next) = segments.next() {
        return Err(unsupported(format!("the attribute {head}.{next}")));
    }
    Ok(value)
}

fn param<'a>(
    segments: &mut impl Iterator<Item = &'a str>,
    params: &Params,
) -> Result<String, Unsupported> {
    let Params::Object(root) = params else {
        return Err(unsupported("params the runtime may decode differently"));
    };
    let mut node = root;
    let mut key = segments
        .next()
        .ok_or_else(|| unsupported("params as a whole"))?;
    loop {
        if DICT_ATTRIBUTES.contains(&key) {
            return Err(unsupported(format!(
                "the params key {key}, a dict attribute"
            )));
        }
        let value = node
            .get(key)
            .ok_or_else(|| unsupported(format!("the missing params key {key}")))?;
        match (value, segments.next()) {
            (serde_json::Value::Object(map), Some(next)) => {
                node = map;
                key = next;
            }
            (serde_json::Value::String(s), None) => return Ok(s.clone()),
            (serde_json::Value::Number(n), None) if n.is_i64() || n.is_u64() => {
                return Ok(n.to_string());
            }
            (_, None) => {
                return Err(unsupported(format!(
                    "the params key {key}, not a string or an integer"
                )));
            }
            (_, Some(next)) => {
                return Err(unsupported(format!("the attribute {key}.{next}")));
            }
        }
    }
}

/// A Jinja name the native subset accepts: ASCII, not starting with a digit or
/// an underscore (the sandbox refuses private names).
fn is_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Quotes `s` for a shell exactly as Python's `shlex.quote` does.
#[must_use]
pub fn shell_quote(s: &str) -> String {
    if s.is_empty() {
        return "''".to_owned();
    }
    let safe = |c: char| c.is_ascii_alphanumeric() || "_@%+=:,./-".contains(c);
    if s.chars().all(safe) {
        return s.to_owned();
    }
    format!("'{}'", s.replace('\'', "'\"'\"'"))
}

#[cfg(test)]
mod tests;
