//! A virtual-clock host. All model actions go through the actual role tool boundary.
use serde_json::{Value, json};
use std::path::Path;
use superagent_engine::*;
use superagent_sqlite::SqliteStore;

fn open<S: Store>(store: S) -> Result<Engine<S>> {
    Engine::open(
        store,
        "demo",
        Policy {
            targets: vec![],
            version: 1,
            project: Some(ProjectGrant {
                id: "widgets".into(),
                actors: vec!["git:alice".into(), "chat:bob".into()],
                allow_write: true,
            }),
            workers: 1,
            actors: vec!["git:alice".into(), "chat:bob".into()],
            allow_write: true,
            paused: false,
        },
    )
}
fn input(
    p: &mut Engine<impl Store>,
    at: u64,
    d: &str,
    thread: &str,
    text: &str,
    actor: &str,
    addressed: bool,
) -> Result<Receipt> {
    p.handle(
        &format!("stage:{d}"),
        Authority::Host,
        Command::Receive(Incoming {
            target: None,
            delivery: d.into(),
            thread: thread.into(),
            actor: actor.into(),
            text: text.into(),
            addressed,
            can_reply: true,
        }),
        at,
    )?;
    p.handle(
        &format!("confirm:{d}"),
        Authority::Host,
        Command::Confirm { delivery: d.into() },
        at,
    )
}
fn take(p: &mut Engine<impl Store>, at: u64) -> Result<Claim> {
    p.claim_due("simulator", at, 20)?.ok_or(Error::NotFound)
}
fn observe(p: &mut Engine<impl Store>, c: Claim, at: u64, outcome: Outcome) -> Result<Receipt> {
    let key = format!("observe:{}:{}", c.lease.effect, c.lease.epoch);
    p.handle(
        &key,
        Authority::Host,
        Command::Observe {
            lease: c.lease,
            outcome,
        },
        at,
    )
}
fn dispatch(p: &mut Engine<impl Store>, at: u64) -> Result<Id> {
    let c = take(p, at)?;
    let main = Authority::Main(c.lease);
    let ctx = roles::call(
        p,
        main.clone(),
        "read",
        "OrchestratorContext",
        json!({}),
        at,
    )?;
    let goal = &ctx["Evaluate"]["requests"][0]["text"];
    let decision = json!({"action":"dispatch","goal":{"objective":goal,"scope":"write"}});
    let r = roles::call(
        p,
        main,
        &format!("decision:{at}"),
        "OrchestratorDecide",
        decision,
        at,
    )?;
    r["Ticket"].as_u64().ok_or(Error::NotFound)
}
fn start(p: &mut Engine<impl Store>, at: u64) -> Result<Run> {
    let c = take(p, at)?;
    let Effect::SubmitInputs { run, .. } = c.effect.clone() else {
        return Err(Error::Invalid("expected inputs"));
    };
    observe(p, c, at, Outcome::Started)?;
    Ok(run)
}
fn report(p: &mut Engine<impl Store>, r: &Run, at: u64, kind: &str, text: &str) -> Result<Value> {
    roles::call(
        p,
        Authority::Worker(r.clone()),
        &format!("worker:{at}"),
        "AssignmentReport",
        json!({"kind":kind,"summary":text,"evidence":["simulated test log"]}),
        at,
    )
}
fn finish(p: &mut Engine<impl Store>, r: Run, at: u64, through: u64) -> Result<Receipt> {
    p.handle(
        &format!("finish:{at}"),
        Authority::Host,
        Command::Finish {
            run: r,
            success: true,
            consumed_through: through,
        },
        at,
    )
}

fn stage(p: &mut Engine<impl Store>) -> Result<()> {
    if p.snapshot()?.revision != 0 {
        return Err(Error::Conflict);
    }
    input(
        p,
        1,
        "D1",
        "issue:42",
        "Fix empty exports",
        "git:alice",
        true,
    )?;
    let a = dispatch(p, 2)?;
    let prepare = take(p, 3)?;
    observe(
        p,
        prepare,
        3,
        Outcome::Prepared(Resources {
            session: "worker-A".into(),
            workspace: Some("tree-A".into()),
            baseline: Some("base-1".into()),
        }),
    )?;
    let r = start(p, 4)?;
    report(p, &r, 5, "progress", "Tests running")?;
    println!(
        "t=5   T{a} running in {}. All worker slots are busy.",
        r.session
    );
    input(p, 6, "D2", "chat:7", "Review the new API", "chat:bob", true)?;
    let b = dispatch(p, 7)?;
    let snapshot = p.snapshot()?;
    assert_eq!(snapshot.tickets[1].phase, Phase::Queued);
    println!(
        "t=7   Main accepted T{b}. T{a} status: {}",
        snapshot.tickets[0].report.as_ref().unwrap().summary
    );
    input(
        p,
        8,
        "D3",
        "issue:42",
        "Cover the empty table too",
        "git:alice",
        false,
    )?;
    p.handle(
        "cancel-b",
        Authority::Operator,
        Command::Stop { ticket: b },
        9,
    )?;
    assert_eq!(p.snapshot()?.tickets[1].phase, Phase::Stopped);
    println!("t=9   T{b} cancelled before launch. T{a} has a follow-up. Stopping the host.");
    Ok(())
}

fn resume(p: &mut Engine<impl Store>) -> Result<()> {
    let r = p.snapshot()?.running.pop().ok_or(Error::NotFound)?;
    // The simulated runtime confirms that the original session and turn still exist.
    assert!(p.claim_due("restart", 10, 20)?.is_none());
    println!(
        "t=10  Reconciled turn {}. No duplicate worker launch.",
        r.turn
    );
    report(p, &r, 11, "ready", "Original fix complete")?;
    finish(p, r.clone(), 12, 1)?;
    let next = start(p, 13)?;
    assert_eq!(next.session, r.session);
    let ctx = p.worker_context(&next)?;
    assert_eq!(ctx.inputs.len(), 1);
    println!("t=13  Same session consumes: {}", ctx.inputs[0].text);
    assert_eq!(
        report(p, &r, 14, "failed", "late result"),
        Err(Error::Stale)
    );
    input(
        p,
        15,
        "D1",
        "issue:42",
        "Fix empty exports",
        "git:alice",
        true,
    )?;
    report(p, &next, 16, "ready", "Both cases verified")?;
    finish(p, next, 17, 2)?;
    let review = take(p, 18)?;
    roles::call(
        p,
        Authority::Main(review.lease),
        "review",
        "OrchestratorReply",
        json!({"text":"Fixed and verified both export cases."}),
        18,
    )?;
    let send = take(p, 19)?;
    let Effect::SendReply { delivery, text, .. } = &send.effect else {
        return Err(Error::NotFound);
    };
    assert_eq!(delivery, "D1");
    println!("t=19  One reply to {delivery}: {text}");
    observe(
        p,
        send,
        20,
        Outcome::Sent {
            receipt: "platform-1".into(),
        },
    )?;
    assert!(p.snapshot()?.pending_effects.is_empty());
    assert_eq!(p.snapshot()?.tickets.len(), 2);
    println!("PASS  Duplicate delivery and stale worker report had no effect.");
    Ok(())
}

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    match args.as_slice() {
        [] => {
            let temp = tempfile::tempdir()?;
            let db = temp.path().join("simulation.sqlite");
            stage(&mut open(SqliteStore::open(&db)?)?)?;
            resume(&mut open(SqliteStore::open(&db)?)?)?;
        }
        [mode] if mode == "memory" => {
            let mut p = open(MemoryStore::default())?;
            stage(&mut p)?;
            resume(&mut open(p.into_store())?)?;
        }
        [mode, file] if mode == "stage" => stage(&mut open(SqliteStore::open(file)?)?)?,
        [mode, file] if mode == "resume" && Path::new(file).is_file() => {
            resume(&mut open(SqliteStore::open(file)?)?)?
        }
        _ => {
            return Err(
                "usage: superagent-simulator [memory | stage DATABASE | resume DATABASE]".into(),
            );
        }
    }
    Ok(())
}
