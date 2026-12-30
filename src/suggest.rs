//! Name the right command after a wrong one.
use std::ffi::OsString;

use clap::{
    Command, CommandFactory, Error,
    error::{ContextKind, ContextValue, ErrorKind},
};

use crate::cli::Cli;

/// Words from similar tools. Real command names are found without this list.
const OTHER_WORDS: &[(&str, &[&str])] = &[
    ("start", &["podly run", "podly worker start", "podly cluster init"]),
    ("worker status", &["podly cluster workers"]),
    ("describe", &["podly info"]),
    ("inspect", &["podly info"]),
    ("show", &["podly info"]),
    ("exec", &["podly run -- CMD", "podly cluster submit"]),
    ("list", &["podly ls", "podly cluster status"]),
    ("ls", &["podly cluster status"]),
    ("ps", &["podly ls", "podly cluster status"]),
    ("jobs", &["podly cluster status"]),
    ("tasks", &["podly cluster status"]),
    ("queue", &["podly cluster status"]),
    ("workers", &["podly cluster workers"]),
    ("nodes", &["podly cluster workers"]),
    ("log", &["podly cluster logs"]),
    ("tail", &["podly cluster logs"]),
    ("kill", &["podly cluster cancel", "podly stop"]),
];

/// All visible commands whose last word is `word`.
fn named(cmd: &Command, path: &str, word: &str, found: &mut Vec<String>) {
    for sub in cmd.get_subcommands().filter(|c| !c.is_hide_set()) {
        let path = format!("{path} {}", sub.get_name());
        if sub.get_name() == word {
            found.push(path.clone());
        }
        named(sub, &path, word, found);
    }
}

fn commands_for(group: &str, word: &str) -> Vec<String> {
    let mut found = Vec::new();

    let in_group = format!("{group} {word}");
    for (_, commands) in OTHER_WORDS.iter().filter(|(w, _)| *w == word || *w == in_group) {
        found.extend(commands.iter().map(ToString::to_string));
    }
    if found.is_empty() {
        named(&Cli::command(), "podly", word, &mut found);
    }
    // Prefer the group that was typed.
    let (inside, outside): (Vec<_>, Vec<_>) =
        found.into_iter().partition(|command| command.starts_with(&format!("podly {group} ")));
    if inside.is_empty() { outside } else { inside }
}

fn strings(error: &Error, kind: ContextKind) -> Vec<String> {
    match error.get(kind) {
        Some(ContextValue::String(s)) => vec![s.clone()],
        Some(ContextValue::Strings(s)) => s.clone(),
        _ => vec![],
    }
}

fn quoted(commands: &[String]) -> String {
    commands.iter().map(|c| format!("`{c}`")).collect::<Vec<_>>().join(" or ")
}

pub(crate) const SCRIPT_ARGS: &str =
    "to pass arguments to a script, use `--input ./build.sh --entrypoint /job/input/build.sh -- --test`";

/// A better message than Clap's, if there is one.
pub fn explain(error: &Error, args: impl Iterator<Item = OsString>) -> Option<String> {
    let args: Vec<_> = args.map(|a| a.to_string_lossy().into_owned()).filter(|a| a != "help").collect();
    let group = args.iter().find(|a| !a.starts_with('-')).map(String::as_str).unwrap_or_default();
    if !error.use_stderr() || error.kind() == ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand {
        return None;
    }
    if error.kind() == ErrorKind::InvalidSubcommand {
        let word = strings(error, ContextKind::InvalidSubcommand).pop()?;
        let mut parent = &Cli::command();
        let mut path = Vec::new();
        for arg in args.iter().filter(|a| !a.starts_with('-')).take_while(|a| a.as_str() != word) {
            let Some(command) = parent.find_subcommand(arg) else { break };
            path.push(command.get_name());
            parent = command;
        }
        let path = path.join(" ");
        let group = path.as_str();
        match (group, word.as_str()) {
            ("", "restart") => return Some("to restart this sandbox, run `podly stop` then `podly run`".into()),
            ("images", "ls" | "list") => return Some("list local images with `podman images`".into()),
            _ => {}
        }
        let prefix = if group.is_empty() { "podly".into() } else { format!("podly {group}") };
        let mut better = commands_for(group, &word);
        if better.is_empty() {
            let similar = strings(error, ContextKind::SuggestedSubcommand);
            better = similar.iter().map(|name| format!("{prefix} {name}")).collect();
        }
        let problem = format!("there is no `{prefix} {word}`");
        return Some(match &better[..] {
            [] => format!("{problem}. See `{prefix} --help`"),
            better => format!("{problem}. Did you mean {}?", quoted(better)),
        });
    }
    let word = strings(error, ContextKind::InvalidArg).pop()?;
    if error.kind() != ErrorKind::UnknownArgument {
        return None;
    }
    if word.starts_with('-') {
        // Clap suggests `-- --flag` even after a positional script, which
        // takes no arguments. Keep typo hints for Podly's own options.
        if group == "cluster"
            && matches!(args.get(1).map(String::as_str), Some("submit" | "resubmit"))
            && error.get(ContextKind::SuggestedArg).is_none()
        {
            let prefix = args.iter().map(String::as_str).take_while(|a| a.split('=').next() != Some(&word));
            let parsed = Cli::command().try_get_matches_from(std::iter::once("podly").chain(prefix)).ok()?;
            let (_, job) = parsed.subcommand_matches("cluster")?.subcommand()?;
            if job.contains_id("script") {
                return Some(SCRIPT_ARGS.into());
            }
        }
        return None;
    }
    // Arguments may include secrets in -e or in the command itself.
    let usage = match group {
        "run" => "podly run [OPTIONS]",
        "tmp" => "podly tmp [OPTIONS]",
        "attach" => "podly attach NAME",
        "cluster" if args.get(1).is_some_and(|arg| arg == "submit") => {
            return Some("put the command into --cmd: `podly cluster submit --cmd 'COMMAND [ARGS...]'`".into());
        }
        _ => return None,
    };
    Some(format!("put -- before the command to run: `{usage} -- COMMAND [ARGS...]`"))
}

// Elsewhere there are no worker and cluster commands to suggest.
#[cfg(target_os = "linux")]
#[test]
fn wrong_commands_lead_to_the_right_ones() {
    use clap::Parser;
    for (typed, expected) in [
        ("status", "`podly cluster status`?"),
        ("submit", "`podly cluster submit`?"),
        ("start", "`podly run` or `podly worker start` or `podly cluster init`?"),
        ("describe", "`podly info`?"),
        ("cluster submti", "`podly cluster submit`?"),
        ("cluster config get", "`podly cluster config set`?"),
        ("cluster stats", "`podly cluster status`?"),
        ("cluster nodes", "`podly cluster workers`?"),
        ("cluster start", "mean `podly cluster init`?"),
        ("worker status", "`podly cluster workers`?"),
        ("worker join", "mean `podly cluster join`?"),
        ("cluster submit echo private", "`podly cluster submit --cmd 'COMMAND [ARGS...]'`"),
        ("restart", "`podly stop` then `podly run`"),
        ("images ls", "`podman images`"),
        ("images list", "`podman images`"),
        ("tmp --offline ls", "`podly tmp [OPTIONS] -- COMMAND [ARGS...]`"),
        ("run -e KEY=private echo hello", "`podly run [OPTIONS] -- COMMAND [ARGS...]`"),
        ("attach demo echo hello", "`podly attach NAME -- COMMAND [ARGS...]`"),
        ("frobnicate", "See `podly --help`"),
        ("cluster frobnicate", "See `podly cluster --help`"),
    ] {
        let args = || typed.split(' ').map(OsString::from);
        let error = Cli::try_parse_from(std::iter::once("podly".into()).chain(args())).unwrap_err();
        let text = explain(&error, args()).unwrap();
        assert!(!text.contains("private"));
        assert!(text.ends_with(expected), "{typed}: {text}");
    }
    // Every command that we suggest exists.
    for command in OTHER_WORDS.iter().flat_map(|(_, commands)| *commands) {
        let mut cmd = &Cli::command();
        for word in command.split(' ').skip(1).take_while(|w| w.starts_with(char::is_lowercase)) {
            cmd = cmd.find_subcommand(word).unwrap_or_else(|| panic!("{command}"));
        }
    }
}
