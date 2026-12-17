use std::process::Command;

#[test]
fn memory_and_two_sqlite_processes_produce_the_same_trace() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("demo.sqlite");
    let run = |mode: &str| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_superagent-simulator"));
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.creation_flags(0x08000000);
        }
        cmd.arg(mode);
        if mode != "memory" {
            cmd.arg(&db);
        }
        let out = cmd.output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    let expected = run("memory");
    let trace = run("stage") + &run("resume");
    assert_eq!(trace, expected);
    assert!(trace.contains("PASS"));
}
