use rusqlite::Connection;
use std::{path::Path, process, sync::Barrier, thread};
use superagent_engine::*;
use superagent_sqlite::SqliteStore;

type Instance = Engine<SqliteStore>;
fn open(path: &Path) -> Result<Instance> {
    Engine::open(
        SqliteStore::open(path)?,
        "alpha",
        Policy {
            targets: vec![],
            version: 1,
            project: Some(ProjectGrant {
                id: "widgets".into(),
                actors: vec!["alice".into()],
                allow_write: true,
            }),
            workers: 1,
            actors: vec!["alice".into()],
            allow_write: true,
            paused: false,
        },
    )
}
fn event() -> Command {
    Command::Receive(Incoming {
        target: None,
        delivery: "D".into(),
        thread: "issue".into(),
        actor: "alice".into(),
        text: "test".into(),
        addressed: true,
        can_reply: true,
    })
}
fn confirm() -> Command {
    Command::Confirm {
        delivery: "D".into(),
    }
}
fn dispatch() -> Command {
    Command::Decide(Decision::Dispatch {
        goal: Goal {
            workspace_name: None,
            objective: "test".into(),
            acceptance: vec!["check".into()],
            scope: Scope::Write,
        },
    })
}
fn act(p: &mut Instance, id: &str, c: Command, now: Time) -> Receipt {
    p.handle(id, Authority::Host, c, now).unwrap()
}
fn take(p: &mut Instance, now: Time, mode: Mode) -> Claim {
    let c = p.claim_due("driver", now, 10).unwrap().unwrap();
    assert_eq!(c.mode, mode);
    c
}
fn observe(p: &mut Instance, c: Claim, outcome: Outcome, now: Time) {
    act(
        p,
        &format!("result-{}", c.lease.effect),
        Command::Observe {
            lease: c.lease,
            outcome,
        },
        now,
    );
}
fn path(dir: &tempfile::TempDir) -> std::path::PathBuf {
    dir.path().join("engine.sqlite")
}

// Each subprocess exits without running Rust or SQLite destructors. Files next
// to the database represent independent, durable facts in a host runtime.
fn crash_fixture(root: &Path) -> ! {
    let mut p = open(&root.join("engine.sqlite")).unwrap();
    let remember = |key: &str, c: &Claim| {
        let mut f = std::fs::File::create_new(root.join(key)).unwrap();
        serde_json::to_writer(&mut f, c).unwrap();
        f.sync_all().unwrap();
    };
    let recall = |key: &str| -> Claim {
        serde_json::from_slice(&std::fs::read(root.join(key)).unwrap()).unwrap()
    };
    let reconcile = |p: &mut Instance, key: &str, now| {
        let old = recall(key);
        let c = take(p, now, Mode::Inspect);
        assert_eq!(old.effect, c.effect);
        assert_eq!(old.lease.effect, c.lease.effect);
        assert!(c.lease.epoch > old.lease.epoch);
        c
    };
    match std::env::var("SUPERAGENT_CRASH_STEP").unwrap().as_str() {
        "stage" => {
            act(&mut p, "in", event(), 1);
        }
        "decide" => {
            assert_eq!(p.snapshot().unwrap().staged, ["D"]);
            assert!(p.claim_due("driver", 10, 10).unwrap().is_none());
            assert_eq!(act(&mut p, "in", event(), 11), Receipt::Staged);
            act(&mut p, "confirm", confirm(), 11);
            let main = take(&mut p, 11, Mode::Execute);
            remember("main", &main);
            p.handle("dispatch", Authority::Main(main.lease), dispatch(), 11)
                .unwrap();
        }
        "prepare" => {
            let main = recall("main");
            let t = p.snapshot().unwrap().tickets[0].assignment.ticket;
            assert_eq!(
                p.handle("dispatch", Authority::Main(main.lease), dispatch(), 25),
                Ok(Receipt::Ticket(t))
            );
            let c = take(&mut p, 25, Mode::Execute);
            assert!(matches!(c.effect, Effect::PrepareAssignment { .. }));
            remember("tree", &c);
        }
        "submit" => {
            let c = reconcile(&mut p, "tree", 40);
            observe(
                &mut p,
                c,
                Outcome::Prepared(Resources {
                    session: "worker".into(),
                    workspace: Some("tree".into()),
                    baseline: Some("sha".into()),
                }),
                40,
            );
            let c = take(&mut p, 40, Mode::Execute);
            assert!(matches!(c.effect, Effect::SubmitInputs { .. }));
            remember("turn", &c);
        }
        "report" => {
            let c = reconcile(&mut p, "turn", 55);
            observe(&mut p, c, Outcome::Started, 55);
            let run = p.snapshot().unwrap().running.pop().unwrap();
            p.handle(
                "report",
                Authority::Worker(run),
                Command::Report(Report {
                    kind: ReportKind::Ready,
                    summary: "passed".into(),
                    evidence: vec!["log".into()],
                }),
                56,
            )
            .unwrap();
        }
        "finish" => {
            assert!(p.claim_due("driver", 70, 10).unwrap().is_none());
            let run = p.snapshot().unwrap().running.pop().unwrap();
            act(
                &mut p,
                "finish",
                Command::Finish {
                    run,
                    success: true,
                    consumed_through: 1,
                },
                70,
            );
        }
        "send" => {
            let c = take(&mut p, 85, Mode::Execute);
            assert!(
                matches!(c.effect,Effect::WakeMain(MainTask::Review{ref ticket,..}) if ticket.phase==Phase::Ready)
            );
            p.handle(
                "reply",
                Authority::Main(c.lease),
                Command::Reply {
                    text: "done".into(),
                },
                85,
            )
            .unwrap();
            let c = take(&mut p, 85, Mode::Execute);
            remember("post", &c);
        }
        "receipt" => {
            let c = reconcile(&mut p, "post", 100);
            assert!(matches!(&c.effect,Effect::SendReply{delivery,..} if delivery=="D"));
            observe(
                &mut p,
                c,
                Outcome::Sent {
                    receipt: "posted".into(),
                },
                100,
            );
        }
        _ => panic!(),
    }
    process::exit(87)
}

#[test]
fn repeated_process_loss_does_not_recreate_resources_turns_or_posts() {
    if let Some(dir) = std::env::var_os("SUPERAGENT_CRASH_TEST_DIR") {
        crash_fixture(Path::new(&dir));
    }
    let dir = tempfile::tempdir().unwrap();
    for step in [
        "stage", "decide", "prepare", "submit", "report", "finish", "send", "receipt",
    ] {
        let mut child = process::Command::new(std::env::current_exe().unwrap());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            child.creation_flags(0x08000000);
        }
        let result = child
            .args([
                "--exact",
                "repeated_process_loss_does_not_recreate_resources_turns_or_posts",
            ])
            .env("SUPERAGENT_CRASH_TEST_DIR", dir.path())
            .env("SUPERAGENT_CRASH_STEP", step)
            .output()
            .unwrap();
        assert_eq!(
            result.status.code(),
            Some(87),
            "{step}: {}",
            String::from_utf8_lossy(&result.stdout)
        );
    }
    let mut p = open(&path(&dir)).unwrap();
    let c: Claim =
        serde_json::from_slice(&std::fs::read(dir.path().join("post")).unwrap()).unwrap();
    assert_eq!(
        p.reply_receipt(c.lease.effect).unwrap().as_deref(),
        Some("posted")
    );
    assert!(p.claim_due("done", 200, 10).unwrap().is_none());
    let s = p.snapshot().unwrap();
    assert_eq!(s.tickets.len(), 1);
    assert_eq!(s.tickets[0].phase, Phase::Ready);
    assert_eq!(p.audit(0, 100).unwrap().len() as u64, s.revision);
}

#[test]
fn simultaneous_claims_and_decisions_have_one_winner() {
    let dir = tempfile::tempdir().unwrap();
    let db = path(&dir);
    let mut p = open(&db).unwrap();
    let mut q = open(&db).unwrap();
    act(&mut p, "in", event(), 1);
    act(&mut p, "c", confirm(), 2);
    let barrier = Barrier::new(2);
    let claim = |p: &mut Instance, owner| {
        barrier.wait();
        p.claim_due(owner, 3, 10).unwrap()
    };
    let (a, b) = thread::scope(|scope| {
        let a = scope.spawn(|| claim(&mut p, "a"));
        let b = scope.spawn(|| claim(&mut q, "b"));
        (a.join().unwrap(), b.join().unwrap())
    });
    assert_ne!(a.is_some(), b.is_some());
    let main = Authority::Main(a.or(b).unwrap().lease);
    let decide = |p: &mut Instance, id| {
        barrier.wait();
        p.handle(id, main.clone(), dispatch(), 4)
    };
    let results = thread::scope(|scope| {
        let a = scope.spawn(|| decide(&mut p, "a"));
        let b = scope.spawn(|| decide(&mut q, "b"));
        [a.join().unwrap(), b.join().unwrap()]
    });
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, Ok(Receipt::Ticket(_))))
            .count(),
        1
    );
    assert!(results.contains(&Err(Error::Stale)));
    assert_eq!(p.snapshot().unwrap().tickets.len(), 1);
    assert_eq!(q.snapshot().unwrap().pending_effects.len(), 1);
}

#[test]
fn journal_failure_rolls_back_state_and_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let db = path(&dir);
    let mut p = open(&db).unwrap();
    let c = Connection::open(&db).unwrap();
    c.execute_batch(
        "CREATE TRIGGER abort_audit BEFORE INSERT ON audit BEGIN SELECT RAISE(ABORT,'fault'); END;",
    )
    .unwrap();
    assert!(matches!(
        p.handle("in", Authority::Host, event(), 1),
        Err(Error::Storage(_))
    ));
    assert_eq!(p.snapshot().unwrap().revision, 0);
    assert!(p.snapshot().unwrap().staged.is_empty());
    c.execute_batch("DROP TRIGGER abort_audit").unwrap();
    act(&mut p, "in", event(), 2);
    assert_eq!(p.snapshot().unwrap().staged, ["D"]);
    assert_eq!(p.audit(0, 10).unwrap().len(), 1);
}

#[test]
fn migration_preserves_replays_and_old_records() {
    let dir = tempfile::tempdir().unwrap();
    let db = path(&dir);
    let mut p = open(&db).unwrap();
    act(&mut p, "in", event(), 1);
    drop(p);
    let c = Connection::open(&db).unwrap();
    c.execute_batch(
        "ALTER TABLE instances DROP COLUMN format;
    UPDATE instances SET state=json_remove(state,'$.sent','$.failures','$.held','$.handed_back');
    UPDATE audit SET record=json_remove(record,'$.details');
    PRAGMA user_version=1;",
    )
    .unwrap();
    drop(c);
    let mut p = open(&db).unwrap();
    assert_eq!(act(&mut p, "in", event(), 2), Receipt::Staged);
    assert_eq!(p.snapshot().unwrap().revision, 1);
    assert_eq!(p.audit(0, 1).unwrap()[0].details, "");
    assert_eq!(act(&mut p, "c", confirm(), 3), Receipt::Accepted);
}

#[test]
fn unknown_or_corrupt_records_are_never_reset() {
    let dir = tempfile::tempdir().unwrap();
    let db = path(&dir);
    drop(open(&db).unwrap());
    let c = Connection::open(&db).unwrap();
    for sql in [
        "PRAGMA user_version=999",
        "PRAGMA user_version=2; UPDATE instances SET format=999",
        "UPDATE instances SET format=1,revision=42",
        "UPDATE instances SET revision=0,state='bad'",
    ] {
        c.execute_batch(sql).unwrap();
        assert!(open(&db).is_err());
    }
    assert_eq!(
        c.query_row("SELECT state FROM instances", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "bad"
    );
}
