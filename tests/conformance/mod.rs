//! One host contract, exercised against every storage adapter with virtual time.
use super::backend;
use serde_json::json;
use superagent_engine::*;

fn policy() -> Policy {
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
        allow_write: false,
        paused: false,
    }
}
fn event(d: &str, thread: &str) -> Incoming {
    Incoming {
        target: None,
        delivery: d.into(),
        thread: thread.into(),
        actor: "alice".into(),
        text: format!("request {d}"),
        addressed: true,
        can_reply: true,
    }
}
fn decision() -> Decision {
    Decision::Dispatch {
        goal: Goal {
            workspace_name: None,
            objective: "review".into(),
            acceptance: vec!["verify".into()],
            scope: Scope::Read,
        },
    }
}
fn report(kind: ReportKind) -> Command {
    Command::Report(Report {
        kind,
        summary: "status".into(),
        evidence: vec![],
    })
}
fn prepared(name: &str) -> Outcome {
    Outcome::Prepared(Resources {
        session: name.into(),
        workspace: Some(format!("tree-{name}")),
        baseline: None,
    })
}
struct Host<S> {
    engine: Engine<S>,
    now: Time,
    serial: u64,
}
fn host() -> Host<impl Store> {
    Host {
        engine: Engine::open(backend(), "instance", policy()).unwrap(),
        now: 10,
        serial: 0,
    }
}
impl<S: Store> Host<S> {
    fn call(&mut self, a: Authority, c: Command) -> Result<Receipt> {
        self.serial += 1;
        self.engine
            .handle(&format!("req-{}", self.serial), a, c, self.now)
    }
    fn host(&mut self, c: Command) -> Receipt {
        self.call(Authority::Host, c).unwrap()
    }
    fn op(&mut self, c: Command) -> Receipt {
        self.call(Authority::Operator, c).unwrap()
    }
    fn put(&mut self, e: Incoming) -> Receipt {
        let delivery = e.delivery.clone();
        self.host(Command::Receive(e));
        self.host(Command::Confirm { delivery })
    }
    fn poll(&mut self) -> Option<Claim> {
        self.engine.claim_due("host", self.now, 10).unwrap()
    }
    fn take(&mut self) -> Claim {
        self.poll().unwrap()
    }
    fn observe(&mut self, c: Claim, outcome: Outcome) {
        self.host(Command::Observe {
            lease: c.lease,
            outcome,
        });
    }
    fn dispatch(&mut self) -> Id {
        let main = Authority::Main(self.take().lease);
        let Receipt::Ticket(t) = self.call(main, Command::Decide(decision())).unwrap() else {
            panic!()
        };
        t
    }
    fn start(&mut self) -> Run {
        let c = self.take();
        let Effect::SubmitInputs { run, .. } = c.effect.clone() else {
            panic!()
        };
        self.observe(c, Outcome::Started);
        run
    }
    fn launch(&mut self) -> Run {
        self.dispatch();
        let c = self.take();
        self.observe(c, prepared("A"));
        self.start()
    }
    fn finish(&mut self, r: &Run, success: bool, n: u64) {
        self.host(Command::Finish {
            run: r.clone(),
            success,
            consumed_through: n,
        });
    }
    fn status(&self) -> TicketView {
        self.engine.snapshot().unwrap().tickets.remove(0)
    }
}

#[test]
fn dispatch_routes_original_inputs_without_synthesized_criteria() {
    let schema = roles::main_tools()
        .into_iter()
        .find(|tool| tool.name == "OrchestratorDecide")
        .unwrap()
        .parameters
        .to_value();
    assert!(!schema.to_string().contains("acceptance"));
    let legacy = serde_json::to_value(decision()).unwrap();
    assert_eq!(
        serde_json::from_value::<Decision>(legacy).unwrap(),
        decision()
    );

    let mut h = host();
    h.put(event("D1", "issue"));
    h.put(event("D2", "issue"));
    let main = Authority::Main(h.take().lease);
    let args = |title: &str, scope: &str| json!({"action":"dispatch","goal":{"objective":title,"scope":scope}});
    for (request, value, error) in [
        ("empty", args(" ", "read"), Error::Invalid("goal")),
        ("write", args("title", "write"), Error::Forbidden),
    ] {
        assert_eq!(
            roles::call(
                &mut h.engine,
                main.clone(),
                request,
                "OrchestratorDecide",
                value,
                h.now
            ),
            Err(error)
        );
    }
    roles::call(
        &mut h.engine,
        main,
        "route",
        "OrchestratorDecide",
        args("title", "read"),
        h.now,
    )
    .unwrap();
    let c = h.take();
    h.observe(c, prepared("A"));
    let run = h.start();
    let ctx = h.engine.worker_context(&run).unwrap();
    assert_eq!(ctx.mandate.origin, "D1");
    assert!(ctx.mandate.goal.acceptance.is_empty());
    assert_eq!(
        ctx.inputs
            .iter()
            .map(|i| i.text.as_str())
            .collect::<Vec<_>>(),
        ["request D1", "request D2"]
    );
}

#[test]
fn assignment_scope_is_bound_to_current_resources_and_does_not_reopen_a_run() {
    for scope in [Scope::Read, Scope::Write] {
        let mut h = host();
        h.op(Command::SetPolicy(Policy {
            version: 2,
            allow_write: true,
            ..policy()
        }));
        h.put(event("D", "issue"));
        let main = Authority::Main(h.take().lease);
        let Decision::Dispatch { mut goal } = decision() else {
            unreachable!()
        };
        goal.scope = scope;
        h.call(main, Command::Decide(Decision::Dispatch { goal }))
            .unwrap();
        let a = h.status().assignment;
        assert_eq!(h.engine.assignment_scope(&a, "A"), Err(Error::Stale));
        let c = h.take();
        h.observe(c, prepared("A"));
        let run = h.start();
        assert_eq!(h.engine.assignment_scope(&a, "other"), Err(Error::Stale));
        assert_eq!(h.engine.assignment_scope(&a, "A"), Ok(scope));
        h.call(Authority::Worker(run.clone()), report(ReportKind::Ready))
            .unwrap();
        h.finish(&run, true, 1);
        let before = h.engine.snapshot().unwrap();
        assert_eq!(h.engine.assignment_scope(&a, "A"), Ok(scope));
        assert_eq!(h.engine.snapshot().unwrap(), before);
        assert_eq!(h.engine.worker_context(&run), Err(Error::Stale));
        h.host(Command::Revoke {
            delivery: "D".into(),
        });
        assert!(h.engine.assignment_scope(&a, "A").is_err());
    }
}

#[test]
fn staged_delivery_and_decision_replays_are_independent() {
    let mut h = host();
    let e = event("D1", "issue");
    let stage = Command::Receive(e.clone());
    assert_eq!(
        h.engine.handle("stage", Authority::Host, stage.clone(), 1),
        Ok(Receipt::Staged)
    );
    assert!(h.poll().is_none());
    assert_eq!(h.engine.snapshot().unwrap().staged, ["D1"]);
    assert_eq!(
        h.engine.handle(
            "stage",
            Authority::Host,
            Command::Receive(event("D2", "issue")),
            2
        ),
        Err(Error::Conflict)
    );
    h.put(e.clone());
    assert_eq!(
        h.engine.handle("stage", Authority::Host, stage, 3),
        Ok(Receipt::Staged)
    );
    assert_eq!(h.put(e.clone()), Receipt::Accepted);
    assert_eq!(
        h.call(
            Authority::Host,
            Command::Receive(Incoming {
                text: "changed".into(),
                ..e
            })
        ),
        Err(Error::Conflict)
    );
    let main = Authority::Main(h.take().lease);
    let d = Command::Decide(decision());
    let first = h
        .engine
        .handle("decide", main.clone(), d.clone(), 10)
        .unwrap();
    let rev = h.engine.snapshot().unwrap().revision;
    assert_eq!(
        h.engine.handle("decide", main.clone(), d.clone(), 999),
        Ok(first)
    );
    assert_eq!(h.engine.snapshot().unwrap().revision, rev);
    assert_eq!(h.call(main, d), Err(Error::Stale));
    assert_eq!(h.engine.snapshot().unwrap().tickets.len(), 1);
    assert_eq!(h.status().pending, 1);
    assert_eq!(h.engine.audit(rev - 1, 1).unwrap()[0].action, "decide");
}

#[test]
fn tools_cannot_supply_identity_change_scope_or_cross_roles() {
    let mut h = host();
    let tools = roles::main_tools();
    let names: Vec<_> = tools.iter().map(|tool| tool.name).collect();
    assert_eq!(
        names,
        [
            "OrchestratorContext",
            "OrchestratorTasks",
            "OrchestratorDecide",
            "OrchestratorReply"
        ]
    );
    for name in names {
        assert!(
            roles::MAIN_PROMPT.contains(name),
            "Missing tool in prompt: {name}"
        );
    }
    assert_eq!(roles::worker_tools().len(), 3);
    assert!(roles::WORKER_PROMPT.contains("AssignmentReport"));
    assert_eq!(
        h.call(
            Authority::Host,
            Command::Receive(Incoming {
                actor: "mallory".into(),
                ..event("bad", "issue")
            })
        ),
        Err(Error::Forbidden)
    );
    h.put(event("D1", "issue"));
    let main = Authority::Main(h.take().lease);
    let tool = |h: &mut Host<_>, args| {
        roles::call(
            &mut h.engine,
            main.clone(),
            "d",
            "OrchestratorDecide",
            args,
            10,
        )
    };
    assert!(matches!(
        tool(
            &mut h,
            json!({"action":"answer","text":"hello","delivery":"other"})
        ),
        Err(Error::Encoding(_))
    ));
    assert_eq!(
        tool(
            &mut h,
            json!({"action":"dispatch","goal":{"objective":"edit","acceptance":["test"],"scope":"write"}})
        ),
        Err(Error::Forbidden)
    );
    assert_eq!(
        h.call(main.clone(), Command::SetPolicy(policy())),
        Err(Error::Forbidden)
    );
    tool(&mut h, serde_json::to_value(decision()).unwrap()).unwrap();
    let c = h.take();
    h.observe(c, prepared("A"));
    let mut r = h.start();
    let worker = Authority::Worker(r.clone());
    assert_eq!(
        roles::call(
            &mut h.engine,
            worker.clone(),
            "x",
            "OrchestratorTasks",
            json!({}),
            10
        ),
        Err(Error::Forbidden)
    );
    assert!(matches!(
        roles::call(
            &mut h.engine,
            worker,
            "x",
            "AssignmentReport",
            json!({"kind":"ready","summary":"ok","ticket":1}),
            10
        ),
        Err(Error::Encoding(_))
    ));
    r.instance = "other".into();
    assert_eq!(h.engine.worker_context(&r), Err(Error::Stale));
}

#[test]
fn full_worker_pool_and_busy_main_do_not_block_stop_or_followup() {
    let mut h = host();
    h.put(event("D1", "issue"));
    let r = h.launch();
    h.call(Authority::Worker(r.clone()), report(ReportKind::Progress))
        .unwrap();
    assert!(h.poll().is_none());
    h.put(event("D2", "chat"));
    let queued = h.dispatch();
    assert_eq!(h.engine.snapshot().unwrap().tickets[1].phase, Phase::Queued);
    h.put(event("D3", "third"));
    let main = h.take();
    assert_eq!(
        h.engine.main_tasks(&main.lease, h.now).unwrap()[0]
            .report
            .as_ref()
            .unwrap()
            .kind,
        ReportKind::Progress
    );
    h.op(Command::Stop { ticket: queued });
    h.put(Incoming {
        addressed: false,
        ..event("D4", "issue")
    });
    h.call(Authority::Worker(r.clone()), report(ReportKind::Ready))
        .unwrap();
    h.finish(&r, true, 1);
    let next = h.start();
    assert_eq!(next.session, r.session);
    assert_ne!(next.turn, r.turn);
    assert_eq!(h.engine.worker_context(&next).unwrap().inputs[0].seq, 2);
    assert_eq!(
        h.engine.snapshot().unwrap().tickets[1].phase,
        Phase::Stopped
    );
    assert_eq!(
        h.call(Authority::Worker(r), report(ReportKind::Failed)),
        Err(Error::Stale)
    );
    assert!(h.poll().is_none());
}

#[test]
fn batch_before_claim_and_supplement_during_decision() {
    let mut h = host();
    assert_eq!(
        h.put(Incoming {
            addressed: false,
            ..event("ambient", "issue")
        }),
        Receipt::Ignored
    );
    h.put(event("one", "issue"));
    h.put(event("two", "issue"));
    let c = h.take();
    let MainTask::Evaluate { requests, .. } = h.engine.main_context(&c.lease, h.now).unwrap()
    else {
        panic!()
    };
    assert_eq!(requests.len(), 2);
    h.put(event("three", "issue"));
    assert!(h.poll().is_none());
    h.call(Authority::Main(c.lease), Command::Decide(decision()))
        .unwrap();
    let c = h.take();
    h.observe(c, prepared("A"));
    let r = h.start();
    let ctx = h.engine.worker_context(&r).unwrap();
    assert_eq!(
        ctx.inputs
            .iter()
            .map(|i| i.delivery.as_str())
            .collect::<Vec<_>>(),
        ["one", "two", "three"]
    );
    assert_eq!(
        h.call(Authority::Worker(r.clone()), Command::HandBack { seq: 1 }),
        Err(Error::Forbidden)
    );
    h.call(Authority::Worker(r.clone()), Command::HandBack { seq: 2 })
        .unwrap();
    assert_eq!(
        h.call(Authority::Worker(r), Command::HandBack { seq: 2 }),
        Err(Error::Conflict)
    );
    let c = h.take();
    assert!(
        matches!(c.effect,Effect::WakeMain(MainTask::Evaluate{ref requests,..}) if requests[0].delivery=="two")
    );
}

#[test]
fn expiry_and_unknown_are_inspection_only_until_absence_is_proven() {
    let mut h = host();
    h.put(event("one", "issue"));
    let original = h.take();
    h.now = 20;
    let inspect = h.take();
    assert_eq!(inspect.mode, Mode::Inspect);
    assert_eq!(inspect.lease.effect, original.lease.effect);
    assert_eq!(
        h.engine.main_context(&inspect.lease, h.now),
        Err(Error::Stale)
    );
    assert_eq!(
        h.call(
            Authority::Main(original.lease.clone()),
            Command::Decide(decision())
        ),
        Err(Error::Stale)
    );
    h.observe(inspect, Outcome::Unknown { inspect_after: 5 });
    assert!(h.poll().is_none());
    h.now += 5;
    let inspect = h.take();
    assert_eq!(inspect.mode, Mode::Inspect);
    h.observe(inspect, Outcome::Absent { retry_after: 1 });
    assert!(h.poll().is_none());
    h.now += 1;
    let retry = h.take();
    assert_eq!(retry.mode, Mode::Execute);
    assert_eq!(retry.lease.effect, original.lease.effect);
    assert_eq!(retry.lease.epoch, 4);
}

#[test]
fn stop_fences_reports_and_reserves_slot_until_cancel_confirmed() {
    let mut h = host();
    h.put(event("D", "issue"));
    let r = h.launch();
    let ticket = r.assignment.ticket;
    h.put(event("E", "chat"));
    h.dispatch();
    h.op(Command::Stop { ticket });
    assert_eq!(h.status().phase, Phase::Stopping);
    let c = h.take();
    assert!(matches!(c.effect,Effect::CancelExecution{operation,..} if operation==r.turn));
    assert!(h.poll().is_none());
    let rev = h.engine.snapshot().unwrap().revision;
    for _ in 0..2 {
        assert_eq!(
            h.engine.handle(
                "late",
                Authority::Worker(r.clone()),
                report(ReportKind::Ready),
                h.now
            ),
            Err(Error::Stale)
        );
    }
    let audit = h.engine.audit(rev, 10).unwrap();
    assert_eq!(audit.len(), 1);
    assert_eq!(audit[0].receipt, Some(Receipt::RejectedStale));
    h.observe(
        c,
        Outcome::Failed {
            reason: "offline".into(),
        },
    );
    assert!(h.poll().is_none());
    assert_eq!(h.engine.next_due().unwrap(), Some(1010));
    h.now += 1000;
    let retry = h.take();
    assert_eq!(retry.mode, Mode::Inspect);
    h.observe(retry, Outcome::Cancelled);
    assert_eq!(h.status().phase, Phase::Stopped);
    assert_eq!(h.put(event("followup", "issue")), Receipt::Ignored);
    assert!(
        matches!(h.take().effect,Effect::PrepareAssignment{assignment,..} if assignment.ticket!=ticket)
    );
}

#[test]
fn policy_change_invalidates_decisions_and_revoke_cancels_even_when_paused() {
    let mut h = host();
    h.put(event("D", "issue"));
    let old = h.take();
    h.op(Command::SetPolicy(Policy {
        version: 2,
        ..policy()
    }));
    assert_eq!(
        h.call(Authority::Main(old.lease), Command::Decide(decision())),
        Err(Error::Stale)
    );
    let r = h.launch();
    h.op(Command::SetPolicy(Policy {
        version: 3,
        paused: true,
        actors: vec![],
        ..policy()
    }));
    assert_eq!(h.engine.worker_context(&r), Err(Error::Stale));
    let c = h.take();
    h.engine.check_execute(&c.lease, h.now).unwrap();
    h.observe(c, Outcome::Cancelled);
    assert_eq!(h.status().phase, Phase::Stopped);
    assert_eq!(h.engine.next_due().unwrap(), None);
    assert_eq!(
        h.call(
            Authority::Host,
            Command::Confirm {
                delivery: "D".into()
            }
        ),
        Err(Error::Forbidden)
    );
}

#[test]
fn ready_is_provisional_failure_wins_retry_requires_fresh_resources() {
    let mut h = host();
    h.put(event("D", "issue"));
    let r = h.launch();
    let ticket = r.assignment.ticket;
    h.call(Authority::Worker(r.clone()), report(ReportKind::Ready))
        .unwrap();
    assert_eq!(h.status().phase, Phase::Running);
    assert!(h.poll().is_none());
    assert_eq!(
        h.call(
            Authority::Host,
            Command::Finish {
                run: r.clone(),
                success: true,
                consumed_through: 0
            }
        ),
        Err(Error::Invalid("consumption watermark"))
    );
    h.finish(&r, false, 0);
    assert_eq!(h.status().phase, Phase::Failed);
    assert_eq!(h.status().report.unwrap().kind, ReportKind::Failed);
    h.op(Command::Retry { ticket });
    assert_eq!(
        h.engine.assignment_scope(&r.assignment, &r.session),
        Err(Error::Stale)
    );
    let c = h.take();
    assert_eq!(
        h.call(
            Authority::Host,
            Command::Observe {
                lease: c.lease.clone(),
                outcome: prepared("A")
            }
        ),
        Err(Error::Conflict)
    );
    h.observe(c, prepared("B"));
    let next = h.start();
    assert_eq!(next.assignment.generation, 2);
    assert_eq!(
        h.engine.attempts(ticket).unwrap()[0]
            .resources
            .as_ref()
            .unwrap()
            .session,
        "A"
    );
    assert_eq!(
        h.call(Authority::Worker(r), report(ReportKind::Ready)),
        Err(Error::Stale)
    );
    h.finish(&next, true, 1);
    assert_eq!(h.status().phase, Phase::AwaitingReport);
}

#[test]
fn operator_answer_and_pr_followup_continue_the_same_session() {
    let mut h = host();
    h.put(event("D", "issue"));
    let r = h.launch();
    let ticket = r.assignment.ticket;
    h.call(Authority::Worker(r.clone()), report(ReportKind::Question))
        .unwrap();
    h.finish(&r, true, 1);
    let review = h.take();
    assert_eq!(h.status().phase, Phase::AwaitingAnswer);
    let revision = h.status().revision;
    let answer = Command::Answer {
        ticket,
        revision,
        text: "yes".into(),
    };
    h.op(answer.clone());
    assert_eq!(h.call(Authority::Operator, answer), Err(Error::Stale));
    assert_eq!(
        h.engine.main_context(&review.lease, h.now),
        Err(Error::Stale)
    );
    let r2 = h.start();
    assert_eq!(h.engine.worker_context(&r2).unwrap().inputs[0].text, "yes");
    h.call(Authority::Worker(r2.clone()), report(ReportKind::Ready))
        .unwrap();
    h.finish(&r2, true, 2);
    h.host(Command::Link {
        thread: "pr".into(),
        ticket,
    });
    assert_eq!(
        h.put(Incoming {
            addressed: false,
            ..event("D2", "pr")
        }),
        Receipt::Ticket(ticket)
    );
    let next = h.start();
    assert_eq!(next.session, r.session);
    h.call(Authority::Worker(next.clone()), report(ReportKind::Ready))
        .unwrap();
    h.finish(&next, true, 3);
    let c = h.take();
    h.call(
        Authority::Main(c.lease),
        Command::Reply {
            text: "done".into(),
        },
    )
    .unwrap();
    assert!(matches!(h.take().effect,Effect::SendReply{delivery,..} if delivery=="D2"));
}

#[test]
fn revoked_inflight_post_can_only_be_reconciled() {
    for sent in [true, false] {
        let mut h = host();
        h.put(event("D", "chat"));
        let c = h.take();
        h.call(
            Authority::Main(c.lease),
            Command::Decide(Decision::Answer {
                text: "answer".into(),
            }),
        )
        .unwrap();
        let post = h.take();
        let id = post.lease.effect;
        h.engine.check_execute(&post.lease, h.now).unwrap();
        h.host(Command::Revoke {
            delivery: "D".into(),
        });
        assert_eq!(
            h.engine.check_execute(&post.lease, h.now),
            Err(Error::Stale)
        );
        h.now += 10;
        let inspect = h.take();
        assert_eq!(inspect.mode, Mode::Inspect);
        h.observe(
            inspect,
            if sent {
                Outcome::Sent {
                    receipt: "posted".into(),
                }
            } else {
                Outcome::Absent { retry_after: 0 }
            },
        );
        assert!(h.poll().is_none());
        assert_eq!(h.engine.reply_receipt(id).unwrap().is_some(), sent);
    }
}

#[test]
fn no_reply_capability_and_unconfirmed_revocation_are_respected() {
    let mut h = host();
    h.host(Command::Receive(event("A", "thread")));
    h.host(Command::Revoke {
        delivery: "A".into(),
    });
    assert!(h.engine.snapshot().unwrap().staged.is_empty());
    assert_eq!(
        h.call(
            Authority::Host,
            Command::Confirm {
                delivery: "A".into()
            }
        ),
        Err(Error::Forbidden)
    );
    h.put(Incoming {
        can_reply: false,
        ..event("D", "issue")
    });
    let c = h.take();
    let main = Authority::Main(c.lease);
    assert_eq!(
        h.call(
            main.clone(),
            Command::Decide(Decision::Clarify {
                text: "why?".into()
            })
        ),
        Err(Error::Forbidden)
    );
    h.call(main, Command::Decide(decision())).unwrap();
    let c = h.take();
    h.observe(c, prepared("A"));
    let r = h.start();
    h.call(Authority::Worker(r.clone()), report(ReportKind::Ready))
        .unwrap();
    h.finish(&r, true, 1);
    assert!(h.poll().is_none());
}

#[test]
fn failed_main_is_visible_and_operator_can_retry() {
    let mut h = host();
    h.put(event("D", "issue"));
    let c = h.take();
    let id = c.lease.effect;
    h.observe(
        c,
        Outcome::Failed {
            reason: "missing decision".into(),
        },
    );
    assert!(h.poll().is_none());
    assert_eq!(
        h.engine.snapshot().unwrap().failed_effects,
        [(id, "missing decision".into())]
    );
    h.op(Command::Requeue { effect: id });
    h.dispatch();
    assert!(h.engine.snapshot().unwrap().failed_effects.is_empty());
}

#[test]
fn uncertain_preparation_cannot_be_revived_after_stop() {
    let mut h = host();
    h.put(event("D", "issue"));
    let ticket = h.dispatch();
    let c = h.take();
    h.op(Command::Stop { ticket });
    assert_eq!(h.status().phase, Phase::Stopping);
    assert_eq!(
        h.call(
            Authority::Host,
            Command::Observe {
                lease: c.lease,
                outcome: prepared("A")
            }
        ),
        Err(Error::Stale)
    );
    let cancel = h.take();
    h.observe(cancel, Outcome::Cancelled);
    assert!(h.poll().is_none());
}

#[test]
fn delayed_batch_does_not_block_other_threads_or_lose_followups() {
    let mut h = host();
    h.put(event("D", "issue"));
    let c = h.take();
    h.put(event("E", "issue"));
    h.observe(c, Outcome::Unknown { inspect_after: 100 });
    assert!(h.poll().is_none());
    h.put(event("F", "chat"));
    let other = h.take();
    assert!(
        matches!(other.effect,Effect::WakeMain(MainTask::Evaluate{ref requests,..}) if requests[0].delivery=="F")
    );
}

#[test]
fn race_with_start_acknowledgement_can_be_replayed() {
    let mut h = host();
    h.put(event("D", "issue"));
    h.dispatch();
    let prep = h.take();
    h.observe(prep, prepared("A"));
    let c = h.take();
    let Effect::SubmitInputs { run, .. } = c.effect.clone() else {
        panic!()
    };
    let auth = Authority::Worker(run);
    let ready = report(ReportKind::Ready);
    assert_eq!(
        h.engine.handle("early", auth.clone(), ready.clone(), 10),
        Err(Error::NotStarted)
    );
    h.observe(c, Outcome::Started);
    assert_eq!(
        h.engine.handle("early", auth, ready, 11),
        Ok(Receipt::Recorded)
    );
}

#[test]
fn handback_cannot_cycle_or_reappear_after_retry() {
    let mut h = host();
    h.put(event("D", "issue"));
    h.put(event("E", "issue"));
    let run = h.launch();
    let ticket = run.assignment.ticket;
    h.call(Authority::Worker(run.clone()), Command::HandBack { seq: 2 })
        .unwrap();
    let main = Authority::Main(h.take().lease);
    assert_eq!(
        h.call(main.clone(), Command::Decide(Decision::Attach { ticket })),
        Err(Error::Conflict)
    );
    h.call(
        main,
        Command::Decide(Decision::Ignore {
            reason: "out of scope".into(),
        }),
    )
    .unwrap();
    h.finish(&run, false, 0);
    h.op(Command::Retry { ticket });
    let c = h.take();
    h.observe(c, prepared("B"));
    let next = h.start();
    let inputs = h.engine.worker_context(&next).unwrap().inputs;
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0].delivery, "D");
}

#[test]
fn instance_scopes_isolate_even_identical_local_ids() {
    let mut h = host();
    h.put(event("D", "thread"));
    let r = h.launch();
    let store = h.engine.into_store();
    let mut other = Host {
        engine: Engine::open(store, "other", policy()).unwrap(),
        now: 10,
        serial: 0,
    };
    other.put(event("D", "thread"));
    let second = other.launch();
    assert_eq!(r.turn, second.turn);
    assert_eq!(other.engine.worker_context(&r), Err(Error::Stale));
    assert_eq!(
        other.engine.worker_context(&second).unwrap().inputs.len(),
        1
    );
    let first = Engine::open(
        other.engine.into_store(),
        "instance",
        Policy {
            version: 3,
            paused: true,
            ..policy()
        },
    )
    .unwrap();
    assert_eq!(first.snapshot().unwrap().policy, policy());
    first.worker_context(&r).unwrap();
}

#[test]
fn a_batch_cannot_borrow_reply_rights_from_the_first_message() {
    let mut h = host();
    h.put(event("first", "chat"));
    h.put(Incoming {
        can_reply: false,
        ..event("second", "chat")
    });
    let c = h.take();
    assert!(matches!(
        c.effect,
        Effect::WakeMain(MainTask::Evaluate {
            allow_write: false,
            ..
        })
    ));
    let auth = Authority::Main(c.lease);
    assert_eq!(
        h.call(
            auth.clone(),
            Command::Decide(Decision::Answer {
                text: "answer".into()
            })
        ),
        Err(Error::Forbidden)
    );
    h.call(
        auth,
        Command::Decide(Decision::Ignore {
            reason: "input only".into(),
        }),
    )
    .unwrap();
    assert!(h.poll().is_none());
}

#[test]
fn coordinator_lives_without_a_project_and_never_retargets_old_inputs() {
    let mut h = host();
    h.op(Command::SetPolicy(Policy {
        version: 2,
        project: None,
        ..policy()
    }));
    h.put(event("one", "room"));
    h.op(Command::SetPolicy(Policy {
        version: 3,
        ..policy()
    }));
    let c = h.take();
    assert!(matches!(
        c.effect,
        Effect::WakeMain(MainTask::Evaluate { project: None, .. })
    ));
    let main = Authority::Main(c.lease);
    assert_eq!(
        h.call(main.clone(), Command::Decide(decision())),
        Err(Error::Forbidden)
    );
    assert!(matches!(
        h.call(
            main,
            Command::Decide(Decision::Answer { text: "ok".into() })
        ),
        Ok(Receipt::Reply(_))
    ));
    let reply = h.take();
    h.observe(
        reply,
        Outcome::Sent {
            receipt: "sent".into(),
        },
    );
    h.put(event("two", "issue"));
    let r = h.launch();
    assert_eq!(r.instance, "instance");
    assert_eq!(r.assignment.project, "widgets");
    assert_eq!(h.engine.worker_context(&r).unwrap().project, "widgets");
    h.op(Command::SetPolicy(Policy {
        version: 4,
        project: None,
        ..policy()
    }));
    assert_eq!(h.status().phase, Phase::Stopping);
    assert!(matches!(h.take().effect, Effect::CancelExecution { .. }));
}

#[test]
fn project_limits_cannot_be_bypassed_via_batching_or_tools() {
    let mut h = host();
    let mut p = policy();
    p.actors.push("bob".into());
    p.version += 1;
    p.allow_write = true;
    p.project.as_mut().unwrap().allow_write = false;
    h.op(Command::SetPolicy(p));
    h.put(event("one", "thread"));
    h.put(Incoming {
        actor: "bob".into(),
        ..event("two", "thread")
    });
    let c = h.take();
    let MainTask::Evaluate {
        requests,
        allow_write,
        ..
    } = h.engine.main_context(&c.lease, h.now).unwrap()
    else {
        panic!()
    };
    assert_eq!(requests.len(), 1);
    assert!(!allow_write);
    let Decision::Dispatch { mut goal } = decision() else {
        panic!()
    };
    goal.scope = Scope::Write;
    let auth = Authority::Main(c.lease);
    assert_eq!(
        h.call(auth.clone(), Command::Decide(Decision::Dispatch { goal })),
        Err(Error::Forbidden)
    );
    let Receipt::Ticket(ticket) = h.call(auth, Command::Decide(decision())).unwrap() else {
        panic!()
    };
    let other = h.take();
    assert!(h.engine.main_tasks(&other.lease, h.now).unwrap().is_empty());
    assert_eq!(
        h.call(
            Authority::Main(other.lease),
            Command::Decide(Decision::Attach { ticket })
        ),
        Err(Error::Forbidden)
    );
    assert_eq!(
        h.put(Incoming {
            actor: "bob".into(),
            ..event("three", "thread")
        }),
        Receipt::Ignored
    );
}

#[test]
fn owner_commands_are_lease_and_revision_bound_and_resume_the_session() {
    let mut h = host();
    h.put(event("one", "issue"));
    let run = h.launch();
    h.finish(&run, true, 1);
    let t = h.status();
    let review = h.take();
    h.call(
        Authority::Main(review.lease),
        Command::Reply {
            text: "checking".into(),
        },
    )
    .unwrap();
    let sent = h.take();
    h.observe(
        sent,
        Outcome::Sent {
            receipt: "r".into(),
        },
    );
    h.put(event("two", "owner"));
    let key = h.take().lease;
    let action = Management::RequestStatus {
        ticket: t.assignment.ticket,
        revision: t.revision,
    };
    let cmd = |owner: &str| Command::Manage {
        owner: owner.into(),
        lease: key.clone(),
        action: action.clone(),
    };
    assert_eq!(
        h.call(Authority::Operator, cmd("other")),
        Err(Error::Forbidden)
    );
    assert_eq!(
        h.call(Authority::Main(key.clone()), cmd("alice")),
        Err(Error::Forbidden)
    );
    assert!(
        h.engine
            .history(&key, "other", t.assignment.ticket, h.now)
            .is_err()
    );
    h.op(cmd("alice"));
    assert_eq!(h.call(Authority::Operator, cmd("alice")), Err(Error::Stale));
    let second = h.start();
    assert_eq!(run.session, second.session);
    assert!(h.engine.worker_context(&second).unwrap().inputs[0].report_only);
    assert_eq!(
        h.engine.worker_context(&second).unwrap().inputs[0].actor,
        "coordinator"
    );
    assert_eq!(
        h.engine
            .history(&key, "alice", t.assignment.ticket, h.now)
            .unwrap()
            .0
            .len(),
        2
    );
    h.call(
        Authority::Worker(second.clone()),
        report(ReportKind::Blocked),
    )
    .unwrap();
    h.finish(&second, true, 2);
    let t = h.status();
    h.op(Command::Manage {
        lease: key.clone(),
        owner: "alice".into(),
        action: Management::Retry {
            ticket: t.assignment.ticket,
            revision: t.revision,
            fresh: false,
        },
    });
    assert_eq!(h.start().session, run.session);
}

#[test]
fn ack_is_exactly_once_and_result_can_return_to_original_channel() {
    let mut h = host();
    h.put(event("origin", "chat"));
    let key = h.take().lease;
    let Receipt::Ticket(id) = h
        .call(
            Authority::Main(key),
            Command::DecideAck {
                decision: decision(),
                text: "checking".into(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let ack = h.take();
    assert!(matches!(&ack.effect,Effect::SendReply{delivery,..} if delivery=="origin"));
    let ack_id = ack.lease.effect;
    h.observe(
        ack,
        Outcome::Sent {
            receipt: "receipt".into(),
        },
    );
    let prep = h.take();
    h.observe(prep, prepared("one"));
    let run = h.start();
    let auth = Authority::Worker(run.clone());
    assert_eq!(
        h.call(
            auth.clone(),
            Command::Acknowledge {
                delivery: "origin".into(),
                text: "again".into()
            }
        )
        .unwrap(),
        Receipt::Reply(ack_id)
    );
    assert_eq!(
        h.call(
            auth.clone(),
            Command::Acknowledge {
                delivery: "foreign".into(),
                text: "no".into()
            }
        ),
        Err(Error::Forbidden)
    );
    h.host(Command::Link {
        thread: "pr".into(),
        ticket: id,
    });
    h.put(event("review", "pr"));
    h.finish(&run, true, 1);
    let run = h.start();
    let auth = Authority::Worker(run.clone());
    let Command::Report(progress) = report(ReportKind::Progress) else {
        panic!()
    };
    let route = ReportRoute {
        question_for_delivery: Some("review".into()),
        human_action: Some("which?".into()),
        ..Default::default()
    };
    h.call(
        auth.clone(),
        Command::ReportTo {
            report: progress,
            route,
        },
    )
    .unwrap();
    assert_eq!(
        h.engine.pending_question(&run).unwrap().unwrap().0,
        "review"
    );
    let q = h.take();
    assert!(matches!(&q.effect,Effect::SendReply{delivery,..} if delivery=="review"));
    h.observe(
        q,
        Outcome::Sent {
            receipt: "q".into(),
        },
    );
    let Command::Report(ready) = report(ReportKind::Ready) else {
        panic!()
    };
    h.call(
        auth,
        Command::ReportTo {
            report: ready,
            route: ReportRoute::default(),
        },
    )
    .unwrap();
    assert!(h.engine.pending_question(&run).unwrap().is_none());
    h.finish(&run, true, 2);
    let key = h.take().lease;
    h.call(
        Authority::Main(key),
        Command::ReplyTo {
            text: "done".into(),
            purpose: ReplyPurpose::Result,
        },
    )
    .unwrap();
    assert!(matches!(h.take().effect,Effect::SendReply{delivery,..} if delivery=="origin"));
}

#[test]
fn host_observations_survive_an_active_turn_and_replay_once() {
    let mut h = host();
    h.put(event("origin", "issue"));
    let run = h.launch();
    let signal = |assignment| Command::Signal {
        assignment,
        text: "closed".into(),
        report_only: true,
    };
    let mut stale = run.assignment.clone();
    stale.generation += 1;
    assert_eq!(h.call(Authority::Host, signal(stale)), Err(Error::Stale));
    assert_eq!(
        h.call(
            Authority::Worker(run.clone()),
            signal(run.assignment.clone())
        ),
        Err(Error::Forbidden)
    );
    for _ in 0..2 {
        assert_eq!(
            h.engine.handle(
                "pr1/closed",
                Authority::Host,
                signal(run.assignment.clone()),
                h.now
            ),
            Ok(Receipt::Ticket(run.assignment.ticket))
        );
    }
    h.finish(&run, true, 1);
    let next = h.start();
    assert_eq!(next.session, run.session);
    let ctx = h.engine.worker_context(&next).unwrap();
    assert_eq!(ctx.inputs.len(), 1);
    assert!(ctx.inputs[0].report_only);
    assert_eq!(ctx.inputs[0].actor, "coordinator");
    assert_eq!(ctx.inputs[0].delivery, "origin");
    let legacy: Input =
        serde_json::from_value(json!({"seq":1,"actor":"a","delivery":"d","text":"x"})).unwrap();
    assert!(!legacy.report_only);
}

#[test]
fn named_dispatch_cannot_borrow_another_binding_or_the_default() {
    let mut h = host();
    let mut p = policy();
    p.version = 2;
    p.targets = vec![ProjectGrant {
        id: "other".into(),
        ..p.project.clone().unwrap()
    }];
    h.op(Command::SetPolicy(p.clone()));
    h.put(Incoming {
        target: Some("other".into()),
        ..event("A", "issue")
    });
    let run = h.launch();
    assert_eq!(run.assignment.project, "other");
    h.put(Incoming {
        target: Some("missing".into()),
        ..event("B", "elsewhere")
    });
    let c = h.take();
    assert!(matches!(
        c.effect,
        Effect::WakeMain(MainTask::Evaluate { project: None, .. })
    ));
    assert_eq!(
        h.call(Authority::Main(c.lease), Command::Decide(decision())),
        Err(Error::Forbidden)
    );
    p.version += 1;
    p.targets.clear();
    h.op(Command::SetPolicy(p));
    assert_eq!(h.status().phase, Phase::Stopping);
}
