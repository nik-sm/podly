use std::{
    io::Write,
    path::Path,
    process::{Command, Stdio},
};

/// Write an executable script in another process. If this process had the file
/// open for writing, a process that another test starts at that moment would
/// inherit the open file. Running the script then fails with "Text file busy".
pub fn write_program(path: &Path, text: &str) {
    let mut sh = Command::new("/bin/sh")
        .args(["-c", "cat >\"$0\" && chmod 755 \"$0\""])
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    sh.stdin.take().unwrap().write_all(text.as_bytes()).unwrap();
    assert!(sh.wait().unwrap().success());
}
