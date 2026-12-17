use crate::*;

impl State {
    pub(crate) fn schedule(&mut self, now: Time) -> Result<()> {
        if self.policy().paused {
            return Ok(());
        }
        let used = self.tickets.values().filter(|t| t.busy()).count();
        let free = (self.policy().workers as usize).saturating_sub(used);
        let mut queued: Vec<_> = self
            .tickets
            .values()
            .filter(|t| t.phase == Phase::Queued)
            .map(|t| (t.priority, t.assignment.ticket))
            .collect();
        queued.sort_unstable();
        for (_, id) in queued.into_iter().take(free) {
            let t = self.ticket(id)?;
            if !self.policy().permits(&t.assignment.project, &t.mandate) {
                return Err(Error::Forbidden);
            }
            self.source(&t.mandate.origin)?;
            if t.resources.is_some() {
                self.submit(id, now)?;
            } else {
                let op = self.enqueue(Effect::PrepareAssignment {
                    assignment: t.assignment.clone(),
                    mandate: t.mandate.clone(),
                });
                let t = self.edit(id)?;
                t.phase = Phase::Preparing;
                t.submitted = Some(op);
                t.touch(now);
            }
        }
        Ok(())
    }

    fn submit(&mut self, id: Id, now: Time) -> Result<()> {
        // The next effect ID is also the logical turn ID.
        let turn = self.next_id();
        let t = self.ticket(id)?;
        let run = Run {
            instance: self.instance.clone(),
            assignment: t.assignment.clone(),
            turn,
            session: t.resources.as_ref().ok_or(Error::Stale)?.session.clone(),
        };
        let context = WorkerContext {
            project: t.assignment.project.clone(),
            mandate: t.mandate.clone(),
            inputs: t.pending.clone(),
        };
        let op = self.enqueue(Effect::SubmitInputs { run, context });
        let t = self.edit(id)?;
        t.phase = Phase::Submitting;
        t.submitted = Some(op);
        t.touch(now);
        Ok(())
    }

    fn eligible(&self) -> impl Iterator<Item = (&Id, &state::Job)> {
        let paused = self.policy().paused;
        let main_busy = self
            .effects
            .values()
            .any(|j| matches!(j.effect, Effect::WakeMain(_)) && j.lease.is_some());
        let mut threads = std::collections::BTreeSet::new();
        self.effects.iter().filter(move |(_, j)| {
            // A retry delay must not let a later batch on this thread overtake it.
            if let Effect::WakeMain(MainTask::Evaluate { requests, .. }) = &j.effect
                && !threads.insert(requests[0].thread.clone())
            {
                return false;
            }
            match j.effect {
                Effect::CancelExecution { .. } => true,
                Effect::SendReply { .. } if j.withdrawn => true,
                Effect::WakeMain(_) => !paused && (!main_busy || j.lease.is_some()),
                _ => !paused,
            }
        })
    }
    pub(crate) fn next_due(&self) -> Option<Time> {
        self.eligible().map(|(_, job)| job.due).min()
    }

    pub(crate) fn claim(
        &mut self,
        instance: &str,
        owner: &str,
        now: Time,
        ttl: Time,
    ) -> Result<Option<Claim>> {
        let until = now
            .checked_add(ttl)
            .ok_or(Error::Invalid("deadline overflow"))?;
        if owner.trim().is_empty() || ttl == 0 {
            return Err(Error::Invalid("lease"));
        }
        let next = self
            .eligible()
            .filter(|(_, job)| job.due <= now)
            .min_by_key(|(id, j)| (!matches!(j.effect, Effect::CancelExecution { .. }), **id))
            .map(|(id, _)| *id);
        let Some(id) = next else { return Ok(None) };
        let job = self.effects.get_mut(&id).ok_or(Error::NotFound)?;
        if job.lease.is_some() {
            job.inspect = true;
        }
        job.epoch += 1;
        let lease = Lease {
            effect: id,
            instance: instance.into(),
            epoch: job.epoch,
            owner: owner.into(),
        };
        job.lease = Some(lease.clone());
        job.due = until;
        let mode = if job.inspect {
            Mode::Inspect
        } else {
            Mode::Execute
        };
        Ok(Some(Claim {
            lease,
            until,
            mode,
            effect: job.effect.clone(),
        }))
    }

    pub(crate) fn check_lease(&self, key: &Lease, now: Time) -> Result<&state::Job> {
        let job = self.effects.get(&key.effect).ok_or(Error::Stale)?;
        if job.due <= now || job.lease.as_ref() != Some(key) {
            return Err(Error::Stale);
        }
        Ok(job)
    }
    pub(crate) fn main_task(&self, key: &Lease, now: Time) -> Result<&MainTask> {
        let job = self.check_lease(key, now)?;
        if self.policy().paused || job.inspect {
            return Err(Error::Stale);
        }
        match &job.effect {
            Effect::WakeMain(task) => Ok(task),
            _ => Err(Error::Forbidden),
        }
    }

    pub(crate) fn observe(&mut self, key: &Lease, outcome: Outcome, now: Time) -> Result<Receipt> {
        self.check_lease(key, now)?;
        let mut job = self.effects.remove(&key.effect).ok_or(Error::Stale)?;
        if job.withdrawn && matches!(outcome, Outcome::Absent { .. } | Outcome::Failed { .. }) {
            return Ok(Receipt::Recorded);
        }
        match outcome {
            Outcome::Absent { retry_after: delay }
            | Outcome::Unknown {
                inspect_after: delay,
            } => {
                job.inspect = matches!(outcome, Outcome::Unknown { .. });
                job.due = now
                    .checked_add(delay)
                    .ok_or(Error::Invalid("deadline overflow"))?;
                job.lease = None;
                self.effects.insert(key.effect, job);
                return Ok(Receipt::Recorded);
            }
            Outcome::Failed { ref reason } => {
                if reason.trim().is_empty() {
                    return Err(Error::Invalid("failure reason"));
                }
                self.failures.insert(key.effect, reason.clone());
                match &job.effect {
                    Effect::CancelExecution { .. } => {
                        // A failed cancel cannot establish that the execution ended.
                        job.lease = None;
                        job.inspect = true;
                        job.due = now.saturating_add(1000);
                        self.effects.insert(key.effect, job);
                    }
                    Effect::PrepareAssignment { assignment, .. }
                    | Effect::SubmitInputs {
                        run: Run { assignment, .. },
                        ..
                    } => {
                        let id = assignment.ticket;
                        let t = self.edit(id)?;
                        t.phase = Phase::Failed;
                        t.submitted = None;
                        t.report = Some(Report {
                            kind: ReportKind::Failed,
                            summary: reason.clone(),
                            evidence: vec![],
                        });
                        t.touch(now);
                        self.review(id)?;
                    }
                    _ => {
                        self.held.insert(key.effect, job.effect);
                    }
                }
                return Ok(Receipt::Recorded);
            }
            _ => {}
        }
        match (job.effect, outcome) {
            (Effect::PrepareAssignment { assignment, .. }, Outcome::Prepared(resources)) => {
                if resources.session.trim().is_empty() {
                    return Err(Error::Invalid("session"));
                }
                if self.tickets.values().any(|t| {
                    t.resources
                        .iter()
                        .chain(t.prior.iter().filter_map(|a| a.resources.as_ref()))
                        .any(|r| {
                            r.session == resources.session
                                || (resources.workspace.is_some()
                                    && r.workspace == resources.workspace)
                        })
                }) {
                    return Err(Error::Conflict);
                }
                let id = assignment.ticket;
                self.edit(id)?.resources = Some(resources);
                self.submit(id, now)?;
            }
            (Effect::SubmitInputs { run, context }, Outcome::Started) => {
                let t = self.edit(run.assignment.ticket)?;
                t.phase = Phase::Running;
                t.report = None;
                t.active = Some((run, context));
                t.touch(now);
            }
            (Effect::CancelExecution { assignment, .. }, Outcome::Cancelled) => {
                let t = self.edit(assignment.ticket)?;
                t.phase = Phase::Stopped;
                t.submitted = None;
                t.active = None;
                t.touch(now);
            }
            (Effect::SendReply { .. }, Outcome::Sent { receipt }) if !receipt.trim().is_empty() => {
                self.sent.insert(key.effect, receipt);
            }
            _ => return Err(Error::Invalid("outcome does not match effect")),
        }
        self.failures.remove(&key.effect);
        Ok(Receipt::Recorded)
    }

    pub(crate) fn requeue(&mut self, id: Id) -> Result<Receipt> {
        let effect = self.held.remove(&id).ok_or(Error::NotFound)?;
        match &effect {
            Effect::SendReply {
                delivery, ticket, ..
            } => {
                self.source(delivery)?;
                if let Some(t) = ticket
                    && matches!(self.ticket(*t)?.phase, Phase::Stopped | Phase::Stopping)
                {
                    return Err(Error::Stale);
                }
            }
            Effect::WakeMain(MainTask::Evaluate {
                requests, policy, ..
            }) => {
                if self.policy().version != *policy {
                    return Err(Error::Stale);
                }
                for e in requests {
                    self.source(&e.delivery)?;
                    if self.links.contains_key(&e.thread) && !self.handed_back.contains(&e.delivery)
                    {
                        return Err(Error::Stale);
                    }
                }
            }
            Effect::WakeMain(MainTask::Review { ticket, .. }) => {
                if self.ticket(ticket.assignment.ticket)?.revision != ticket.revision {
                    return Err(Error::Stale);
                }
            }
            _ => return Err(Error::Invalid("not a held effect")),
        }
        self.failures.remove(&id);
        self.enqueue(effect);
        Ok(Receipt::Accepted)
    }
}
