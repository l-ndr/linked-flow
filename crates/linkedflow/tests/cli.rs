use anyhow::Result;
use serde_json::{Value, json};
use std::{
    io::Write,
    path::Path,
    process::{Command, Stdio},
};

const LONG: &str = env!("CARGO_BIN_EXE_linkedflow");
const SHORT: &str = env!("CARGO_BIN_EXE_lf");

fn run(dir: &Path, bin: &str, args: &[&str], input: &str) -> Result<String> {
    let mut child = Command::new(bin)
        .current_dir(dir)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child.stdin.take().unwrap().write_all(input.as_bytes())?;
    let out = child.wait_with_output()?;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(String::from_utf8(out.stdout)?.trim().to_owned())
}

#[test]
fn help_and_version_use_the_invoked_name_without_opening_a_store() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for (bin, name) in [(LONG, "linkedflow"), (SHORT, "lf")] {
        for arg in ["-V", "--version"] {
            assert_eq!(
                run(dir.path(), bin, &[arg], "")?,
                format!("{name} {}", env!("CARGO_PKG_VERSION"))
            );
        }
        for arg in ["-h", "--help", "help"] {
            let text = run(dir.path(), bin, &[arg], "")?;
            assert!(text.contains(&format!("{name} DATABASE.lfdb COMMAND")));
            assert!(text.contains("rebuild-filters"));
            assert!(text.contains(&format!("{name} work.lfdb init")));
        }
        run(dir.path(), bin, &["missing.lfdb", "--help"], "")?;
    }
    assert!(dir.path().read_dir()?.next().is_none());
    Ok(())
}

#[test]
fn aliases_share_storage_and_maintenance_outputs_json() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cmd = |bin, args: &[&str], input| run(dir.path(), bin, args, input);
    cmd(LONG, &["work", "init"], "")?;
    let sid = cmd(SHORT, &["work", "new", "Test"], "")?;
    let id = cmd(
        LONG,
        &["work", "append", &sid],
        r#"{"kind":"user","body":"test"}"#,
    )?;
    let read =
        |bin, args: &[&str]| -> Result<Value> { Ok(serde_json::from_str(&cmd(bin, args, "")?)?) };
    let space = read(SHORT, &["work", "space"])?;
    assert!(space["live_bytes"].is_u64());
    assert!(space["catalog_bytes"].as_u64().unwrap() >= space["live_bytes"].as_u64().unwrap());
    assert!(space["table_bytes"]["postings"].as_u64().unwrap() > 0);
    assert_eq!(space["local_segments"], 1);
    assert!(space["catalog_disk_bytes"].is_u64());
    assert!(space["local_segment_disk_bytes"].is_u64());
    assert!(space["local_segment_bytes"].as_u64().unwrap() > 0);
    assert_eq!(space["maintenance"], "skip");
    let report = read(LONG, &["work", "maintain"])?;
    assert_eq!(report["mode"], space["maintenance"]);
    assert_eq!(report["compacted"], false);
    assert_eq!(report["before_bytes"], report["after_bytes"]);
    assert_eq!(read(SHORT, &["work", "verify"])?, json!({"verified":1}));
    assert_eq!(
        read(SHORT, &["work", "search", "test"])?["entities"][0]["id"],
        id
    );
    Ok(())
}

#[test]
fn missing_inputs_produce_actionable_errors() -> Result<()> {
    let dir = tempfile::tempdir()?;
    run(dir.path(), SHORT, &["work", "init"], "")?;
    let sid = run(dir.path(), SHORT, &["work", "new", "Test"], "")?;
    for (args, expected) in [
        (&["work"][..], "lf --help"),
        (&["work", "new"], "title"),
        (&["work", "search"], "terms"),
        (&["work", "get"], "missing argument"),
        (&["work", "ls", "wating"], "waiting"),
        (&["work", "query"], "JSON on stdin"),
        (&["work", "append", &sid], "events on stdin"),
    ] {
        let out = Command::new(SHORT)
            .current_dir(dir.path())
            .args(args)
            .output()?;
        assert!(!out.status.success() && out.stdout.is_empty());
        let err = String::from_utf8(out.stderr)?;
        assert!(err.contains(expected), "{err}");
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_reader_that_leaves_ends_the_command_quietly() -> Result<()> {
    let dir = tempfile::tempdir()?;
    run(dir.path(), SHORT, &["work", "init"], "")?;
    let sid = run(dir.path(), SHORT, &["work", "new", "Test"], "")?;
    // More than a pipe holds, so the command is still writing.
    let event = json!({"kind":"user","body":"x".repeat(1000)}).to_string() + "\n";
    run(
        dir.path(),
        SHORT,
        &["work", "append", &sid],
        &event.repeat(300),
    )?;
    let mut child = Command::new(SHORT)
        .current_dir(dir.path())
        .args(["work", "show", &sid])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    drop(child.stdout.take());
    let out = child.wait_with_output()?;
    assert_eq!(out.status.code(), Some(141));
    assert!(out.stderr.is_empty());
    Ok(())
}

// Kill the process in the middle of appends, many times over one store. All
// that it acknowledged must be there and the store must verify each time.
#[test]
fn acknowledged_events_survive_repeated_kills() -> Result<()> {
    use std::io::{BufRead, BufReader};
    let dir = tempfile::tempdir()?;
    let input = dir.path().join("events");
    let event = json!({"kind":"user","body":"retained ".repeat(100)}).to_string() + "\n";
    std::fs::write(&input, event.repeat(20_000))?;
    run(dir.path(), SHORT, &["work", "init"], "")?;
    let sid = run(dir.path(), SHORT, &["work", "new", "Test"], "")?;
    for round in 1..=8 {
        let mut child = Command::new(SHORT)
            .current_dir(dir.path())
            .args(["work", "append", &sid])
            .stdin(std::fs::File::open(&input)?)
            .stdout(Stdio::piped())
            .spawn()?;
        let mut heads = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut last = String::new();
        for _ in 0..round {
            last = heads.next().unwrap()?;
        }
        std::thread::sleep(std::time::Duration::from_millis(3 * round));
        child.kill()?;
        assert!(!child.wait()?.success(), "finished before it was killed");
        for head in heads {
            last = head?;
        }
        run(dir.path(), SHORT, &["work", "get", &last], "")?;
        run(dir.path(), SHORT, &["work", "verify"], "")?;
    }
    Ok(())
}

#[test]
fn pinned_commands_require_the_original_store() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let stats: Value = serde_json::from_str(&run(dir.path(), SHORT, &["db", "init"], "")?)?;
    let store = stats["store"].as_str().unwrap();
    let invoke = |id: &str, args: &[&str]| {
        Command::new(SHORT)
            .current_dir(dir.path())
            .env("LF_EXPECTED_STORE_ID", id)
            .args(args)
            .output()
    };
    for pin in ["", "invalid", "00000000-0000-0000-0000-000000000000"] {
        for cmd in ["stats", "upgrade"] {
            assert!(!invoke(pin, &["db", cmd])?.status.success());
        }
    }
    assert!(!invoke(store, &["other", "init"])?.status.success());
    assert!(!dir.path().join("other").exists());
    assert!(invoke(store, &["db", "stats"])?.status.success());
    let out = invoke(store, &["db", "upgrade"])?;
    assert!(out.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout)?["version"],
        stats["version"]
    );
    Ok(())
}
