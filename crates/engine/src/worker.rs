use crate::*;

impl State {
    pub(crate) fn report(&mut self, run: &Run, report: Report, now: Time) -> Result<Receipt> {
        self.run(run)?;
        if report.summary.trim().is_empty() {
            return Err(Error::Invalid("summary"));
        }
        let t = self.edit(run.assignment.ticket)?;
        if t.report
            .as_ref()
            .is_some_and(|r| r.kind != ReportKind::Progress)
        {
            return Err(Error::Conflict);
        }
        t.report = Some(report.clone());
        t.touch(now);
        self.reports
            .entry(run.assignment.ticket)
            .or_default()
            .push(ReportRecord {
                generation: run.assignment.generation,
                at: now,
                report,
            });
        Ok(Receipt::Recorded)
    }

    pub(crate) fn hand_back(&mut self, run: &Run, seq: u64) -> Result<Receipt> {
        let context = self.run(run)?;
        let input = context
            .inputs
            .iter()
            .find(|i| i.seq == seq)
            .ok_or(Error::NotFound)?;
        if input.delivery == context.mandate.origin {
            return Err(Error::Forbidden);
        }
        let event = self.source(&input.delivery)?.clone();
        if !self.handed_back.insert(event.delivery.clone()) {
            return Err(Error::Conflict);
        }
        self.edit(run.assignment.ticket)?.returned.insert(seq);
        self.candidate(vec![event]);
        Ok(Receipt::Accepted)
    }

    pub(crate) fn finish(
        &mut self,
        run: &Run,
        success: bool,
        through: u64,
        now: Time,
    ) -> Result<Receipt> {
        let id = run.assignment.ticket;
        let ctx = self.run(run)?;
        let last = ctx.inputs.last().ok_or(Error::Stale)?.seq;
        let previous = self.ticket(id)?.consumed;
        if through < previous || through > last || (success && through != last) {
            return Err(Error::Invalid("consumption watermark"));
        }
        let priority = self.id();
        let t = self.edit(id)?;
        t.active = None;
        t.submitted = None;
        t.consumed = through;
        t.pending
            .retain(|i| i.seq > through && !t.returned.contains(&i.seq));
        t.touch(now);
        if !success {
            t.phase = Phase::Failed;
            t.report = Some(Report {
                kind: ReportKind::Failed,
                summary: "Execution failed".into(),
                evidence: vec![],
            });
        } else if !t.pending.is_empty() {
            // A newer input always wins over an early ready report.
            t.phase = Phase::Queued;
            t.report = None;
            t.priority = priority;
        } else {
            t.phase = match t.report.as_ref().map(|r| r.kind) {
                Some(ReportKind::Ready) => Phase::Ready,
                Some(ReportKind::Question) => Phase::AwaitingAnswer,
                Some(ReportKind::Blocked) => Phase::Blocked,
                Some(ReportKind::Failed) => Phase::Failed,
                Some(ReportKind::Dropped) => Phase::Dropped,
                _ => Phase::AwaitingReport,
            };
        }
        if self.ticket(id)?.phase != Phase::Queued {
            self.review(id)?;
        }
        Ok(Receipt::Recorded)
    }

    pub(crate) fn review(&mut self, id: Id) -> Result<()> {
        let t = self.ticket(id)?;
        let delivery = t.return_to.clone();
        if self.source(&delivery)?.can_reply {
            self.enqueue(Effect::WakeMain(MainTask::Review {
                ticket: t.view(),
                delivery,
            }));
        }
        Ok(())
    }

    pub(crate) fn answer(
        &mut self,
        id: Id,
        revision: u64,
        text: String,
        now: Time,
    ) -> Result<Receipt> {
        if text.trim().is_empty() {
            return Err(Error::Invalid("answer"));
        }
        self.questions.remove(&id);
        let priority = self.id();
        let t = self.edit(id)?;
        if t.revision != revision || t.phase != Phase::AwaitingAnswer {
            return Err(Error::Stale);
        }
        t.push(
            t.mandate.origin.clone(),
            "operator".into(),
            text,
            false,
            priority,
            now,
        );
        self.clear_reviews(id);
        Ok(Receipt::Accepted)
    }

    pub(crate) fn retry(&mut self, id: Id, now: Time) -> Result<Receipt> {
        let t = self.ticket(id)?;
        if !matches!(
            t.phase,
            Phase::Blocked | Phase::Failed | Phase::AwaitingReport
        ) {
            return Err(Error::Stale);
        }
        self.source(&t.mandate.origin)?;
        if !self.policy().permits(&t.assignment.project, &t.mandate) {
            return Err(Error::Forbidden);
        }
        let priority = self.id();
        let t = self.edit(id)?;
        t.prior.push(t.attempt());
        t.assignment.generation += 1;
        t.resources = None;
        t.submitted = None;
        t.report = None;
        t.phase = Phase::Queued;
        t.priority = priority;
        // A new session must receive the original request and accepted supplements.
        t.pending = t
            .history
            .iter()
            .filter(|i| !t.returned.contains(&i.seq))
            .cloned()
            .collect();
        t.consumed = 0;
        t.touch(now);
        self.clear_reviews(id);
        Ok(Receipt::Ticket(id))
    }

    pub(crate) fn stop(&mut self, id: Id, now: Time) -> Result<Receipt> {
        let t = self.ticket(id)?;
        if matches!(t.phase, Phase::Stopped | Phase::Stopping) {
            return Ok(Receipt::Recorded);
        }
        let assignment = t.assignment.clone();
        let operation = t.submitted;
        let running = t.active.is_some();
        let uncertain = operation.is_some_and(|op| {
            self.effects
                .get(&op)
                .is_some_and(|j| j.lease.is_some() || j.inspect)
        });
        if let Some(op) = operation {
            self.effects.remove(&op);
        }
        self.clear_reviews(id);
        let phase = if let Some(op) = operation.filter(|_| running || uncertain) {
            self.enqueue(Effect::CancelExecution {
                assignment,
                operation: op,
            });
            Phase::Stopping
        } else {
            Phase::Stopped
        };
        let t = self.edit(id)?;
        t.phase = phase;
        t.touch(now);
        Ok(Receipt::Recorded)
    }

    pub(crate) fn revoke(&mut self, delivery: &str, now: Time) -> Result<Receipt> {
        self.events
            .get_mut(delivery)
            .ok_or(Error::NotFound)?
            .revoked = true;
        let affected: Vec<_> = self
            .tickets
            .values()
            .filter(|t| t.history.iter().any(|i| i.delivery == delivery))
            .map(|t| t.assignment.ticket)
            .collect();
        for id in affected {
            self.stop(id, now)?;
        }
        self.withdraw_replies(|d, _| d == delivery);
        self.refresh_candidates();
        Ok(Receipt::Recorded)
    }

    fn refresh_candidates(&mut self) {
        let mut keep = vec![];
        self.effects.retain(|_, j| {
            if let Effect::WakeMain(MainTask::Evaluate { requests, .. }) = &j.effect {
                keep.push(requests.clone());
                false
            } else {
                true
            }
        });
        for mut requests in keep {
            requests.retain(|e| self.source(&e.delivery).is_ok());
            if !requests.is_empty() {
                self.candidate(requests);
            }
        }
    }

    pub(crate) fn policy_change(&mut self, new: Policy, now: Time) -> Result<Receipt> {
        new.check()?;
        if new.version <= self.policy().version {
            return Err(Error::Stale);
        }
        let affected: Vec<_> = self
            .tickets
            .values()
            .filter(|t| {
                !new.permits(&t.assignment.project, &t.mandate)
                    || t.history.iter().any(|i| {
                        self.events.get(&i.delivery).is_some_and(|e| {
                            new.grant_for(&e.incoming.actor, e.incoming.target.as_deref())
                                .is_none()
                        })
                    })
            })
            .map(|t| t.assignment.ticket)
            .collect();
        let withdrawn: Vec<_> = self
            .events
            .values()
            .filter(|e| !e.revoked && !new.actors.contains(&e.incoming.actor))
            .map(|e| e.incoming.delivery.clone())
            .collect();
        // Never grant a queued request permissions it did not have at intake.
        for entry in self.events.values_mut() {
            let grant = new.grant_for(&entry.incoming.actor, entry.incoming.target.as_deref());
            if entry.project.as_ref() != grant.map(|g| &g.id) {
                entry.project = None;
            }
            entry.allow_write &= new.allow_write && grant.is_some_and(|g| g.allow_write);
        }
        self.policy = Some(new);
        for id in affected {
            self.stop(id, now)?;
        }
        for d in withdrawn {
            self.revoke(&d, now)?;
        }
        self.refresh_candidates();
        Ok(Receipt::Recorded)
    }
}
