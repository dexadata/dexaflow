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
//! # `BashOperator`'s env and cwd
//!
//! The agent passes the operator's `env`, `append_env` and `cwd` in
//! [`SPEC_ENV`] (#2996). The engine applies them as the agent applies them to
//! a plain `bash -c` and as the Python runtime applies them (#3047): `env`
//! replaces the environment (only the `AIRFLOW_CTX_` variables stay) unless
//! `append_env`, and `cwd` is where bash runs, checked first with Airflow's
//! messages. An env value or a cwd that is templated is rendered with the
//! same subset, unquoted, since it never goes through the shell; anything
//! else in it sends the whole task to the fallback, which reads the spec
//! itself.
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
//! once into a JSON tree; a lookup walks one map per path segment. Building
//! `BashOperator`'s environment is O(n * m) for n variables and m operator
//! variables, a few hundred at most, once per task.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::{Path, PathBuf};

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

/// The variable holding `BashOperator`'s `env`, `append_env` and `cwd` as JSON,
/// set by the agent (`internal/agent/bash.go`) when the task has any of them.
pub const SPEC_ENV: &str = "LEOFLOW_BASH_SPEC";

/// The prefix of the task context variables `BashOperator` always keeps.
pub const CONTEXT_ENV_PREFIX: &str = "AIRFLOW_CTX_";

/// `BashOperator`'s own arguments around the command, as the agent sent them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Spec {
    env: Option<Vec<(String, String)>>,
    append_env: bool,
    cwd: Option<String>,
}

impl Spec {
    /// Reads the spec the agent wrote in [`SPEC_ENV`]: none means the task has
    /// no env and no cwd.
    ///
    /// # Errors
    ///
    /// Returns why the value is not the agent's JSON object.
    pub fn decode(raw: Option<&str>) -> Result<Self, Unsupported> {
        let Some(raw) = raw.filter(|r| !r.is_empty()) else {
            return Ok(Self::default());
        };
        let bad = |what: &str| unsupported(format!("a bash spec with {what}"));
        let value: serde_json::Value =
            serde_json::from_str(raw).map_err(|_| bad("text that is not JSON"))?;
        let serde_json::Value::Object(map) = value else {
            return Err(bad("a value that is not an object"));
        };
        let mut spec = Self::default();
        for (key, value) in map {
            match (key.as_str(), value) {
                ("env", serde_json::Value::Object(vars)) => {
                    let vars = vars
                        .into_iter()
                        .map(|(name, value)| match value {
                            serde_json::Value::String(v) => Ok((name, v)),
                            _ => Err(bad("an env value that is not a string")),
                        })
                        .collect::<Result<_, _>>()?;
                    spec.env = Some(vars);
                }
                ("append_env", serde_json::Value::Bool(b)) => spec.append_env = b,
                ("cwd", serde_json::Value::String(c)) => {
                    spec.cwd = Some(c).filter(|c| !c.is_empty());
                }
                (other, _) => return Err(bad(&format!("the field {other}"))),
            }
        }
        Ok(spec)
    }

    /// Renders the spec's templated values natively, unquoted.
    fn setup(&self, ctx: &Context) -> Result<Setup, Unsupported> {
        let env = self
            .env
            .as_ref()
            .map(|vars| {
                vars.iter()
                    .map(|(name, value)| Ok((name.clone(), render_field(value, ctx)?)))
                    .collect::<Result<_, Unsupported>>()
                    .map(|vars| Env {
                        vars,
                        append: self.append_env,
                    })
            })
            .transpose()?;
        let cwd = self
            .cwd
            .as_deref()
            .map(|c| render_field(c, ctx))
            .transpose()?;
        Ok(Setup { env, cwd })
    }
}

/// Where and with which environment bash runs: the engine's own when unset.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Setup {
    /// `BashOperator`'s environment, built from the engine's at exec.
    pub env: Option<Env>,
    /// The directory bash runs from, relative to the engine's own when
    /// relative.
    pub cwd: Option<String>,
}

/// `BashOperator`'s `env`, rendered, with `append_env`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Env {
    /// The operator's variables, by name.
    pub vars: Vec<(String, String)>,
    /// Add them to the environment instead of replacing it.
    pub append: bool,
}

impl Env {
    /// The environment `BashOperator.get_env` builds from `current`: the
    /// operator's variables added to it (and winning) with `append`,
    /// otherwise the operator's variables, then the `AIRFLOW_CTX_` variables
    /// of `current`, which Airflow adds last.
    #[must_use]
    pub fn apply(
        &self,
        current: impl IntoIterator<Item = (OsString, OsString)>,
    ) -> Vec<(OsString, OsString)> {
        let own = self
            .vars
            .iter()
            .map(|(k, v)| (OsString::from(k), OsString::from(v)));
        let mut out: Vec<(OsString, OsString)> = Vec::new();
        let mut put = |(k, v): (OsString, OsString)| {
            out.retain(|(seen, _)| *seen != k);
            out.push((k, v));
        };
        if self.append {
            current.into_iter().for_each(&mut put);
            own.for_each(&mut put);
        } else {
            own.for_each(&mut put);
            current
                .into_iter()
                .filter(|(k, _)| {
                    k.as_encoded_bytes()
                        .starts_with(CONTEXT_ENV_PREFIX.as_bytes())
                })
                .for_each(&mut put);
        }
        out
    }
}

/// Why a cwd cannot be run from, in Airflow's words, or `None` when it is a
/// directory.
#[must_use]
pub fn cwd_problem(dir: &str) -> Option<String> {
    match std::fs::metadata(dir) {
        Err(_) => Some(format!("Can not find the cwd: {dir}")),
        Ok(meta) if !meta.is_dir() => Some(format!("The cwd {dir} must be a directory")),
        Ok(_) => None,
    }
}

/// Finds `program` the way a shell does, in the directories of `path`, for a
/// program run with an environment of its own: the lookup stays the engine's,
/// as on the agent's plain path, whatever PATH the new environment has.
#[must_use]
pub fn find_program(program: &OsStr, path: Option<&OsStr>) -> Option<PathBuf> {
    if program.as_encoded_bytes().contains(&b'/') {
        return Some(PathBuf::from(program));
    }
    std::env::split_paths(path?)
        .map(|dir| dir.join(program))
        .find(|candidate| is_executable(candidate))
}

fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

/// What the engine does with a Bash task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan {
    /// Print `notice` (when set) on stdout, then replace the engine with `argv`
    /// run as `setup` says.
    Exec {
        /// The program and its arguments.
        argv: Vec<OsString>,
        /// A lifecycle line for the task log.
        notice: Option<String>,
        /// `BashOperator`'s env and cwd; unset for the fallback, which applies
        /// them itself.
        setup: Setup,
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

/// Decides what runs for `args` and `BashOperator`'s `spec` in the run context
/// `ctx`.
#[must_use]
pub fn plan(args: &Args, ctx: &Context, spec: &Spec) -> Plan {
    let bash = |cmd: OsString| vec![OsString::from("bash"), OsString::from("-c"), cmd];
    let setup = match spec.setup(ctx) {
        Ok(setup) => setup,
        Err(why) => return plan_fallback(args, why),
    };
    if !is_templated(args.command.as_encoded_bytes()) {
        return Plan::Exec {
            argv: bash(args.command.clone()),
            notice: None,
            setup,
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
            setup,
        },
        Err(why) => plan_fallback(args, why),
    }
}

/// Hands the whole task to the fallback for `why`, or refuses it without one:
/// what [`plan`] does with anything it does not run natively, a spec it
/// cannot read included.
#[must_use]
pub fn plan_fallback(args: &Args, why: Unsupported) -> Plan {
    if args.fallback.is_empty() {
        return Plan::Refuse(why);
    }
    Plan::Exec {
        argv: args.fallback.clone(),
        notice: Some(format!(
            "[dexaflow] the template runs on the Python runtime: {why}"
        )),
        setup: Setup::default(),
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
        let offset = match b.get(19..)? {
            b"Z" => "+0000".to_owned(),
            [sign @ (b'+' | b'-'), _, _, b':', _, _] => {
                let oh = digits(b, 20, 2)?;
                let om = digits(b, 23, 2)?;
                if oh > 23 || om > 59 {
                    return None;
                }
                // The runtime strips every "-" from isoformat(), the sign of a
                // negative offset included, and keeps "+". A zero offset is
                // "+00:00" whatever sign the input wrote.
                let sign = if *sign == b'+' || (oh == 0 && om == 0) {
                    "+"
                } else {
                    ""
                };
                format!("{sign}{oh:02}{om:02}")
            }
            _ => return None,
        };
        Some(Self {
            date: format!("{year:04}{month:02}{day:02}"),
            time: format!("{hour:02}{minute:02}{second:02}"),
            offset,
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
    render_with(template, ctx, true)
}

/// Renders an env value or a cwd: untouched unless templated, and its values
/// unquoted, as the Python runtime renders those fields.
///
/// # Errors
///
/// Returns why the value is outside the native subset.
pub fn render_field(value: &str, ctx: &Context) -> Result<String, Unsupported> {
    if !is_templated(value.as_bytes()) {
        return Ok(value.to_owned());
    }
    render_with(value, ctx, false)
}

fn render_with(template: &str, ctx: &Context, quote: bool) -> Result<String, Unsupported> {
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
        if quote {
            out.push_str(&shell_quote(&value));
        } else {
            out.push_str(&value);
        }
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
        "ts" => ctx.ts.clone(),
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
