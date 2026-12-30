// A test that cannot read its own fixture has nothing to assert on.
#![allow(clippy::unwrap_used)]

use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;

use super::{
    Args, Context, Env, FALLBACK_FLAG, Plan, RENDERED_NOTICE, Setup, Spec, Unsupported,
    cwd_problem, find_program, is_templated, parse_args, render, render_field, shell_quote,
};

fn plan(args: &Args, ctx: &Context) -> Plan {
    super::plan(args, ctx, &Spec::default())
}

fn ctx(vars: &[(&str, &str)]) -> Context {
    let vars: Vec<(String, String)> = vars
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    Context::from_env(move |name| vars.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone()))
}

fn run_ctx() -> Context {
    ctx(&[
        ("LEOFLOW_DS", "2026-03-04"),
        ("LEOFLOW_TS", "2026-03-04T05:06:07Z"),
        ("LEOFLOW_RUN_ID", "scheduled__2026-03-04T05:06:07+00:00"),
        (
            "LEOFLOW_PARAMS",
            r#"{"name":"a b","n":42,"neg":-7,"big":18446744073709551615,"nested":{"k":"v"},"f":1.5,"b":true,"z":null,"l":[1],"items":"x","q":"it's","_x":"p","x-y":"d","a b":"s","9z":"n","x":"1"}"#,
        ),
    ])
}

fn rendered(template: &str) -> String {
    match render(template, &run_ctx()) {
        Ok(s) => s,
        Err(e) => format!("unsupported: {e}"),
    }
}

fn refused(template: &str) -> bool {
    render(template, &run_ctx()).is_err()
}

// shlex.quote cases, checked against CPython 3.12.
#[test]
fn shell_quote_matches_python_shlex() {
    for (input, want) in [
        ("", "''"),
        ("plain", "plain"),
        ("a-b_c.d/e:f,g=h+i@j%k", "a-b_c.d/e:f,g=h+i@j%k"),
        ("a b", "'a b'"),
        ("it's", r#"'it'"'"'s'"#),
        ("x; rm -rf /", "'x; rm -rf /'"),
        ("$(id)", "'$(id)'"),
        ("caf\u{e9}", "'caf\u{e9}'"),
        ("tab\there", "'tab\there'"),
        ("*", "'*'"),
        ("~", "'~'"),
    ] {
        assert_eq!(shell_quote(input), want, "input {input:?}");
    }
}

#[test]
fn templated_is_the_agents_test() {
    assert!(is_templated(b"echo {{ ds }}"));
    assert!(is_templated(b"{% if x %}y{% endif %}"));
    assert!(!is_templated(b"echo {# note #} ${HOME}"));
    assert!(!is_templated(b"echo { {"));
    assert!(is_templated(b"\xff{{"));
    assert!(!is_templated(b"{"));
    assert!(!is_templated(b""));
}

#[test]
fn renders_the_run_names() {
    assert_eq!(rendered("echo {{ ds }}"), "echo 2026-03-04");
    assert_eq!(rendered("echo {{ds}}"), "echo 2026-03-04");
    assert_eq!(rendered("echo {{\tds\n}}"), "echo 2026-03-04");
    assert_eq!(rendered("echo {{ ts }}"), "echo 2026-03-04T05:06:07Z");
    assert_eq!(
        rendered("echo {{ run_id }}"),
        "echo scheduled__2026-03-04T05:06:07+00:00"
    );
    assert_eq!(rendered("{{ ds_nodash }}"), "20260304");
    assert_eq!(rendered("{{ ts_nodash }}"), "20260304T050607");
    assert_eq!(rendered("{{ ts_nodash_with_tz }}"), "20260304T050607+0000");
}

#[test]
fn renders_params_strings_and_integers_quoted() {
    assert_eq!(rendered("echo {{ params.name }}"), "echo 'a b'");
    assert_eq!(rendered("echo {{ params.n }}"), "echo 42");
    assert_eq!(rendered("echo {{ params.neg }}"), "echo -7");
    assert_eq!(
        rendered("echo {{ params.big }}"),
        "echo 18446744073709551615"
    );
    assert_eq!(rendered("echo {{ params.nested.k }}"), "echo v");
    assert_eq!(rendered("echo {{ params.q }}"), r#"echo 'it'"'"'s'"#);
}

#[test]
fn keeps_literal_text_and_several_expressions() {
    assert_eq!(
        rendered("a {{ ds }} b {{ params.n }} c }} d"),
        "a 2026-03-04 b 42 c }} d"
    );
    assert_eq!(rendered("x{{ ds }}"), "x2026-03-04");
}

#[test]
fn drops_exactly_one_trailing_newline_like_jinja() {
    assert_eq!(rendered("echo {{ ds }}\n"), "echo 2026-03-04");
    assert_eq!(rendered("echo {{ ds }}\n\n"), "echo 2026-03-04\n");
    assert_eq!(rendered("echo {{ ds }}\nnext"), "echo 2026-03-04\nnext");
}

#[test]
fn an_empty_run_value_is_quoted_empty() {
    let c = ctx(&[]);
    assert_eq!(render("echo {{ ds }}", &c), Ok("echo ''".to_owned()));
    assert_eq!(render("echo {{ run_id }}", &c), Ok("echo ''".to_owned()));
}

#[test]
fn refuses_what_it_cannot_render_exactly() {
    for template in [
        "{% if params.n %}x{% endif %}{{ ds }}",
        "{# c #}{{ ds }}",
        "echo {{ ds }}\r\n",
        "echo {{ ds",
        "echo {{- ds }}",
        "echo {{ ds -}}",
        "echo {{+ ds }}",
        "echo {{ ds | upper }}",
        "echo {{ ds ~ 'x' }}",
        "echo {{ ds.upper() }}",
        "echo {{ ds.x }}",
        "echo {{ }}",
        "echo {{ logical_date }}",
        "echo {{ var.value.x }}",
        "echo {{ _private }}",
        "echo {{ 1 }}",
        "echo {{ params }}",
        "echo {{ params.missing }}",
        "echo {{ params.f }}",
        "echo {{ params.b }}",
        "echo {{ params.z }}",
        "echo {{ params.l }}",
        "echo {{ params.nested }}",
        "echo {{ params.items }}",
        "echo {{ params.name.x }}",
        "echo {{ params._x }}",
        "echo {{ params.nested.k.x }}",
        // Keys the JSON has but Jinja cannot name: arithmetic, a syntax
        // error, a private name, a number.
        "echo {{ params.x-y }}",
        "echo {{ params.a b }}",
        "echo {{ params._x }}",
        "echo {{ params.9z }}",
        "echo {{ params.x.1 }}",
    ] {
        assert!(refused(template), "rendered natively: {template:?}");
    }
}

#[test]
fn refusal_names_the_reason() {
    let err = render("echo {{ var.value.x }}", &run_ctx()).err();
    assert_eq!(err, Some(Unsupported("the name var".to_owned())));
}

#[test]
fn whitespace_control_is_named_on_either_side() {
    for template in ["{{- ds }}", "{{+ ds }}", "{{ ds -}}", "{{ ds +}}"] {
        assert_eq!(
            render(template, &run_ctx()),
            Err(Unsupported("whitespace control".to_owned())),
            "{template}"
        );
    }
}

#[test]
fn unreadable_params_refuse_params_but_not_other_names() {
    let c = ctx(&[("LEOFLOW_DS", "d"), ("LEOFLOW_PARAMS", r#"{"x": NaN}"#)]);
    assert!(render("{{ params.x }}", &c).is_err());
    assert_eq!(render("{{ ds }}", &c), Ok("d".to_owned()));
}

#[test]
fn params_that_are_not_an_object_are_empty() {
    for raw in ["", "null", "[1]", "\"s\"", "3"] {
        let c = ctx(&[("LEOFLOW_PARAMS", raw)]);
        assert!(render("{{ params.a }}", &c).is_err(), "params {raw:?}");
    }
    let c = ctx(&[("LEOFLOW_PARAMS", "null")]);
    assert_eq!(render("{{ ds }}", &c), Ok("''".to_owned()));
}

#[test]
fn logical_date_keys_follow_python_isoformat() {
    for (ts, nodash, with_tz) in [
        (
            "2026-03-04T05:06:07Z",
            "20260304T050607",
            "20260304T050607+0000",
        ),
        (
            "2026-03-04T05:06:07+00:00",
            "20260304T050607",
            "20260304T050607+0000",
        ),
        (
            "2026-03-04T05:06:07-00:00",
            "20260304T050607",
            "20260304T050607+0000",
        ),
        (
            "2026-03-04T23:59:59-03:00",
            "20260304T235959",
            "20260304T2359590300",
        ),
        (
            "2026-03-04T05:06:07+23:59",
            "20260304T050607",
            "20260304T050607+2359",
        ),
        (
            "2026-03-04T05:06:07-00:59",
            "20260304T050607",
            "20260304T0506070059",
        ),
        (
            "2024-02-29T00:00:00+05:30",
            "20240229T000000",
            "20240229T000000+0530",
        ),
    ] {
        let c = ctx(&[("LEOFLOW_TS", ts)]);
        assert_eq!(render("{{ ts_nodash }}", &c), Ok(nodash.to_owned()), "{ts}");
        assert_eq!(
            render("{{ ts_nodash_with_tz }}", &c),
            Ok(with_tz.to_owned()),
            "{ts}"
        );
        assert_eq!(
            render("{{ ds_nodash }}", &c),
            Ok(nodash[..8].to_owned()),
            "{ts}"
        );
    }
}

#[test]
fn logical_date_keys_refuse_a_shape_python_may_print_differently() {
    for ts in [
        "",
        "2026-03-04",
        "2026-03-04T05:06:07",
        "2026-03-04T05:06:07.5Z",
        "2026-03-04 05:06:07Z",
        "2026-03-04t05:06:07Z",
        "2026-03-04T05:06:07z",
        "2026-13-04T05:06:07Z",
        "2026-00-04T05:06:07Z",
        "2026-02-29T05:06:07Z",
        "2100-02-29T05:06:07Z",
        "2026-04-31T05:06:07Z",
        "2026-03-00T05:06:07Z",
        "0000-03-04T05:06:07Z",
        "2026-03-04T24:06:07Z",
        "2026-03-04T05:60:07Z",
        "2026-03-04T05:06:60Z",
        "2026-03-04T05:06:07+24:00",
        "2026-03-04T05:06:07+05:60",
        "2026-03-04T05:06:07+0500",
        "2026-03-04T05:06:07+05:00:00",
        "2026-0a-04T05:06:07Z",
        "2026-03-04T05:06:07Zx",
        "2026/03-04T05:06:07Z",
        "2026-03/04T05:06:07Z",
        "2026-03-04T05.06:07Z",
        "2026-03-04T05:06.07Z",
        "2026-03-04T05:06:07+05.00",
        "2026-03-04T05:06:07+",
    ] {
        let c = ctx(&[("LEOFLOW_TS", ts)]);
        assert!(render("{{ ts_nodash }}", &c).is_err(), "parsed {ts:?}");
    }
    let leap = ctx(&[("LEOFLOW_TS", "2000-02-29T00:00:00Z")]);
    assert_eq!(render("{{ ds_nodash }}", &leap), Ok("20000229".to_owned()));
}

#[test]
fn parse_args_reads_command_and_fallback() {
    assert_eq!(
        parse_args(&["echo hi"]),
        Ok(Args {
            command: "echo hi".into(),
            fallback: vec![],
        })
    );
    assert_eq!(
        parse_args(&["echo {{ x }}", FALLBACK_FLAG, "python", "-m", "rt"]),
        Ok(Args {
            command: "echo {{ x }}".into(),
            fallback: vec!["python".into(), "-m".into(), "rt".into()],
        })
    );
    let none: [&str; 0] = [];
    assert!(parse_args(&none).is_err());
    assert!(parse_args(&[""]).is_err());
    assert!(parse_args(&["echo", FALLBACK_FLAG]).is_err());
    assert_eq!(
        parse_args(&["echo", "--other"]),
        Err("unknown argument: --other".to_owned())
    );
}

fn args(command: &str, fallback: &[&str]) -> Args {
    Args {
        command: command.into(),
        fallback: fallback.iter().map(OsString::from).collect(),
    }
}

fn bash(cmd: &str) -> Vec<OsString> {
    vec!["bash".into(), "-c".into(), cmd.into()]
}

#[test]
fn plan_runs_a_plain_command_untouched_and_silently() {
    // A plain command is never rendered: Jinja only runs on a templated one.
    let cmd = "echo '{# not a comment #}' }} $1";
    assert_eq!(
        plan(&args(cmd, &["python"]), &run_ctx()),
        Plan::Exec {
            argv: bash(cmd),
            notice: None,
            setup: Setup::default(),
        }
    );
}

#[test]
fn plan_runs_a_rendered_command_with_the_runtime_notice() {
    assert_eq!(
        plan(&args("echo {{ ds }}", &["python"]), &run_ctx()),
        Plan::Exec {
            argv: bash("echo 2026-03-04"),
            notice: Some(RENDERED_NOTICE.to_owned()),
            setup: Setup::default(),
        }
    );
}

#[test]
fn plan_falls_back_with_a_notice_naming_the_reason() {
    assert_eq!(
        plan(
            &args("echo {{ var.value.x }}", &["python", "-m", "rt"]),
            &run_ctx()
        ),
        Plan::Exec {
            argv: vec!["python".into(), "-m".into(), "rt".into()],
            notice: Some(
                "[dexaflow] the template runs on the Python runtime: the name var".to_owned()
            ),
            setup: Setup::default(),
        }
    );
}

#[test]
fn plan_refuses_without_a_fallback() {
    assert_eq!(
        plan(&args("echo {{ var.value.x }}", &[]), &run_ctx()),
        Plan::Refuse(Unsupported("the name var".to_owned()))
    );
}

#[test]
fn notice_matches_the_python_runtime_line() {
    // runtime/python/leoflow_runtime/runner.py: _lifecycle(...) prints
    // "[dexaflow] " + the message.
    assert_eq!(
        RENDERED_NOTICE,
        "[dexaflow] rendered bash command from the run context"
    );
}

#[test]
fn plan_runs_a_plain_command_that_is_not_utf8_untouched() {
    let raw = OsString::from_vec(b"printf '\xff'".to_vec());
    let plan_args = Args {
        command: raw.clone(),
        fallback: vec!["python".into()],
    };
    assert_eq!(
        plan(&plan_args, &run_ctx()),
        Plan::Exec {
            argv: vec!["bash".into(), "-c".into(), raw],
            notice: None,
            setup: Setup::default(),
        }
    );
}

#[test]
fn plan_hands_a_templated_command_that_is_not_utf8_to_the_runtime() {
    let raw = OsString::from_vec(b"echo \xff {{ ds }}".to_vec());
    let with = Args {
        command: raw.clone(),
        fallback: vec!["python".into()],
    };
    assert_eq!(
        plan(&with, &run_ctx()),
        Plan::Exec {
            argv: vec!["python".into()],
            notice: Some(
                "[dexaflow] the template runs on the Python runtime: a command that is not UTF-8"
                    .to_owned()
            ),
            setup: Setup::default(),
        }
    );
    let without = Args {
        command: raw,
        fallback: vec![],
    };
    assert_eq!(
        plan(&without, &run_ctx()),
        Plan::Refuse(Unsupported("a command that is not UTF-8".to_owned()))
    );
}

#[test]
fn parse_args_keeps_bytes_that_are_not_utf8() {
    let raw = OsString::from_vec(b"\xff".to_vec());
    let parsed = parse_args(&[raw.clone(), "--fallback".into(), raw.clone()]);
    assert_eq!(
        parsed,
        Ok(Args {
            command: raw.clone(),
            fallback: vec![raw.clone()],
        })
    );
    assert_eq!(
        parse_args(&["echo".into(), raw]),
        Err("unknown argument: \u{fffd}".to_owned())
    );
}

fn spec(raw: &str) -> Spec {
    Spec::decode(Some(raw)).unwrap()
}

fn planned(raw_spec: &str, command: &str, fallback: &[&str]) -> Plan {
    super::plan(&args(command, fallback), &run_ctx(), &spec(raw_spec))
}

fn vars(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn os_vars(pairs: &[(&str, &str)]) -> Vec<(OsString, OsString)> {
    pairs
        .iter()
        .map(|(k, v)| (OsString::from(k), OsString::from(v)))
        .collect()
}

#[test]
fn spec_decodes_what_the_agent_writes() {
    // internal/agent/bash.go bashSpecJSON: env only with has_env, append_env
    // only when true, cwd only when set.
    assert_eq!(Spec::decode(None), Ok(Spec::default()));
    assert_eq!(Spec::decode(Some("")), Ok(Spec::default()));
    assert_eq!(
        spec(r#"{"env":{"B":"2","A":"1"},"append_env":true,"cwd":"/tmp"}"#),
        Spec {
            env: Some(vars(&[("A", "1"), ("B", "2")])),
            append_env: true,
            cwd: Some("/tmp".to_owned()),
        }
    );
    assert_eq!(
        spec(r#"{"env":{}}"#),
        Spec {
            env: Some(vec![]),
            ..Spec::default()
        }
    );
}

#[test]
fn spec_refuses_anything_else() {
    for raw in [
        "nope",
        "[]",
        r#"{"env":{"A":1}}"#,
        r#"{"env":[]}"#,
        r#"{"append_env":"yes"}"#,
        r#"{"cwd":3}"#,
        r#"{"other":1}"#,
    ] {
        assert!(Spec::decode(Some(raw)).is_err(), "{raw}");
    }
}

#[test]
fn plan_carries_env_and_cwd_for_bash() {
    assert_eq!(
        planned(
            r#"{"env":{"A":"{{ ds }}","B":"a b"},"cwd":"/w/{{ params.name }}"}"#,
            "echo {{ ds }}",
            &["python"],
        ),
        Plan::Exec {
            argv: bash("echo 2026-03-04"),
            notice: Some(RENDERED_NOTICE.to_owned()),
            setup: Setup {
                // Fields are rendered unquoted: they never reach the shell.
                env: Some(Env {
                    vars: vars(&[("A", "2026-03-04"), ("B", "a b")]),
                    append: false,
                }),
                cwd: Some("/w/a b".to_owned()),
            },
        }
    );
    assert_eq!(
        planned(r#"{"env":{},"append_env":true}"#, "true", &[]),
        Plan::Exec {
            argv: bash("true"),
            notice: None,
            setup: Setup {
                env: Some(Env {
                    vars: vec![],
                    append: true,
                }),
                cwd: None,
            },
        }
    );
}

#[test]
fn plan_hands_a_field_it_does_not_render_to_the_fallback_without_setup() {
    assert_eq!(
        planned(r#"{"cwd":"{{ ds | upper }}"}"#, "true", &["python"]),
        Plan::Exec {
            argv: vec!["python".into()],
            notice: Some(
                "[dexaflow] the template runs on the Python runtime: the expression {{ ds | upper }}"
                    .to_owned()
            ),
            setup: Setup::default(),
        }
    );
    assert_eq!(
        planned(r#"{"env":{"A":"{% if 1 %}x{% endif %}"}}"#, "true", &[]),
        Plan::Refuse(Unsupported("a {% %} statement".to_owned()))
    );
}

#[test]
fn render_field_leaves_an_untemplated_value_alone() {
    // The runtime renders a field only when it has {{ or {%, so a comment
    // marker or a trailing newline stays.
    assert_eq!(
        render_field("{# x #}\n", &run_ctx()),
        Ok("{# x #}\n".to_owned())
    );
    assert_eq!(
        render_field("it's {{ params.q }}\n", &run_ctx()),
        Ok("it's it's".to_owned())
    );
}

#[test]
fn env_replaces_the_environment_keeping_the_context_variables_last() {
    let env = Env {
        vars: vars(&[("AIRFLOW_CTX_DAG_ID", "mine"), ("PATH", "/own")]),
        append: false,
    };
    assert_eq!(
        env.apply(os_vars(&[
            ("PATH", "/bin"),
            ("AIRFLOW_CTX_DAG_ID", "d"),
            ("HOME", "/root"),
            ("AIRFLOW_CTX_TASK_ID", "t"),
        ])),
        os_vars(&[
            ("PATH", "/own"),
            ("AIRFLOW_CTX_DAG_ID", "d"),
            ("AIRFLOW_CTX_TASK_ID", "t"),
        ])
    );
}

#[test]
fn append_env_adds_to_the_environment_and_wins() {
    let env = Env {
        vars: vars(&[("A", "new"), ("C", "3")]),
        append: true,
    };
    assert_eq!(
        env.apply(os_vars(&[("A", "old"), ("B", "2")])),
        os_vars(&[("B", "2"), ("A", "new"), ("C", "3")])
    );
}

#[test]
fn cwd_problem_uses_the_airflow_messages() {
    let dir = std::env::temp_dir();
    let dir = dir.to_str().unwrap();
    assert_eq!(cwd_problem(dir), None);
    let missing = format!("{dir}/dexaflow-no-such-dir-3047");
    assert_eq!(
        cwd_problem(&missing),
        Some(format!("Can not find the cwd: {missing}"))
    );
    let file = std::env::current_exe().unwrap();
    let file = file.to_str().unwrap();
    assert_eq!(
        cwd_problem(file),
        Some(format!("The cwd {file} must be a directory"))
    );
}

#[test]
fn find_program_searches_the_path_and_keeps_a_path_as_is() {
    let exe = std::env::current_exe().unwrap();
    let dir = exe.parent().unwrap().as_os_str().to_owned();
    let name = exe.file_name().unwrap();
    let mut path = OsString::from("/dexaflow-no-such-dir:");
    path.push(&dir);
    assert_eq!(find_program(name, Some(&path)), Some(exe.clone()));
    assert_eq!(find_program(name, None), None);
    assert_eq!(
        find_program("no-such-program-3047".as_ref(), Some(&path)),
        None
    );
    assert_eq!(
        find_program("./x".as_ref(), None),
        Some(std::path::PathBuf::from("./x"))
    );
    // A file that is not executable is not a program.
    let cargo_toml = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    assert_eq!(
        find_program("Cargo.toml".as_ref(), Some(cargo_toml.as_os_str())),
        None
    );
}
