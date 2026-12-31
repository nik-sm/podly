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
    ("cluster describe", &["podly cluster status ID"]),
    ("cluster inspect", &["podly cluster status ID"]),
    ("cluster show", &["podly cluster status ID"]),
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

/// A better message than Clap's, if there is one.
pub fn explain(error: &Error, args: impl Iterator<Item = OsString>) -> Option<String> {
    if !error.use_stderr() || error.kind() == ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand {
        return None;
    }
    let args: Vec<_> = args.map(|a| a.to_string_lossy().into_owned()).collect();
    if error.kind() == ErrorKind::InvalidSubcommand {
        let word = strings(error, ContextKind::InvalidSubcommand).pop()?;
        let mut parent = &Cli::command();
        let mut path = Vec::new();
        for arg in args.iter().filter(|a| *a != "help" && !a.starts_with('-')).take_while(|a| a.as_str() != word) {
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
        let problem = format!("unknown command `{prefix} {word}`");
        return Some(match &better[..] {
            [] => format!("{problem}. See `{prefix} --help`"),
            better => format!("{problem}. Did you mean {}?", quoted(better)),
        });
    }
    if error.kind() != ErrorKind::UnknownArgument {
        return None;
    }
    // Arguments may include secrets in -e or in the command itself.
    let group = args.first()?.as_str();
    if group == "cluster" && matches!(args.get(1)?.as_str(), "submit" | "resubmit") {
        if strings(error, ContextKind::InvalidArg) == ["--image-entrypoint"] {
            return Some("use `--entrypoint default` for the image's entrypoint".into());
        }
        // Ask Clap which positional arguments preceded the error. An option
        // such as --input can also take a script path.
        let parsed = Cli::command().no_binary_name(true).ignore_errors(true).try_get_matches_from(&args).ok()?;
        let (command, job) = parsed.subcommand_matches("cluster")?.subcommand()?;
        if !job.contains_id("script") {
            return None;
        }
        let usage = if command == "submit" { "submit" } else { "resubmit ID" };
        let hint = format!(
            "put script arguments after -- as in `./build.sh -- --test`. For Bash, use `podly cluster {usage} --cmd 'COMMAND [ARGS...]'`"
        );
        return Some(match error.get(ContextKind::SuggestedArg) {
            Some(ContextValue::String(option)) => format!("{hint}. Did you mean the Podly option `{option}`?"),
            _ => hint,
        });
    }
    if strings(error, ContextKind::InvalidArg).pop()?.starts_with('-') {
        return None;
    }
    let usage = match group {
        "run" => "podly run [OPTIONS]",
        "tmp" => "podly tmp [OPTIONS]",
        "attach" => "podly attach NAME",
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
