use crate::{
    state::{Entry, Ticket},
    *,
};

impl State {
    pub(crate) fn receive(&mut self, e: Incoming) -> Result<Receipt> {
        if [&e.delivery, &e.thread, &e.text, &e.actor]
            .iter()
            .any(|s| s.trim().is_empty())
        {
            return Err(Error::Invalid("incoming"));
        }
        if let Some(previous) = self.events.get(&e.delivery) {
            if previous.incoming != e {
                return Err(Error::Conflict);
            }
            if previous.revoked {
                return Err(Error::Forbidden);
            }
            return Ok(if previous.confirmed {
                Receipt::Accepted
            } else {
                Receipt::Staged
            });
        }
        if !self.policy().actors.contains(&e.actor) {
            return Err(Error::Forbidden);
        }
        let grant = self.policy().grant_for(&e.actor, e.target.as_deref());
        self.events.insert(
            e.delivery.clone(),
            Entry {
                project: grant.map(|g| g.id.clone()),
                allow_write: self.policy().allow_write && grant.is_some_and(|g| g.allow_write),
                incoming: e,
                confirmed: false,
                revoked: false,
            },
        );
        Ok(Receipt::Staged)
    }
    pub(crate) fn confirm(&mut self, id: &str, now: Time) -> Result<Receipt> {
        let entry = self.events.get_mut(id).ok_or(Error::NotFound)?;
        if entry.revoked {
            return Err(Error::Forbidden);
        }
        if entry.confirmed {
            return Ok(Receipt::Accepted);
        }
        entry.confirmed = true;
        let target = entry.project.clone();
        let write = entry.allow_write;
        let event = self.source(id)?.clone();
        if let Some(&ticket) = self.links.get(&event.thread) {
            let t = self.ticket(ticket)?;
            if matches!(t.phase, Phase::Stopped | Phase::Stopping)
                || target.as_deref() != Some(t.assignment.project.as_str())
                || (t.mandate.goal.scope == Scope::Write && !write)
            {
                return Ok(Receipt::Ignored);
            }
            self.append(ticket, event, now)?;
            return Ok(Receipt::Ticket(ticket));
        }
        if !event.addressed {
            return Ok(Receipt::Ignored);
        }
        // Merge only before a candidate has been handed to a model.
        for job in self.effects.values_mut().rev() {
            if let Effect::WakeMain(MainTask::Evaluate {
                requests,
                project,
                allow_write,
                ..
            }) = &mut job.effect
                && *project == target
                && *allow_write == write
                && requests[0].thread == event.thread
                && !self.handed_back.contains(&requests[0].delivery)
                && job.epoch == 0
            {
                requests.push(event);
                return Ok(Receipt::Accepted);
            }
        }
        self.candidate(vec![event]);
        Ok(Receipt::Accepted)
    }
    pub(crate) fn candidate(&mut self, requests: Vec<Incoming>) {
        let project = requests
            .first()
            .and_then(|e| self.policy().grant_for(&e.actor, e.target.as_deref()))
            .filter(|grant| {
                requests
                    .iter()
                    .all(|e| self.events[&e.delivery].project.as_ref() == Some(&grant.id))
            })
            .map(|g| g.id.clone());
        let allow_write = project.is_some()
            && requests
                .iter()
                .all(|e| self.events[&e.delivery].allow_write);
        self.enqueue(Effect::WakeMain(MainTask::Evaluate {
            project,
            requests,
            policy: self.policy().version,
            allow_write,
        }));
    }
    fn append(&mut self, ticket: Id, event: Incoming, now: Time) -> Result<()> {
        let t = self.ticket(ticket)?;
        if matches!(t.phase, Phase::Stopped | Phase::Stopping)
            || !self.policy().permits(&t.assignment.project, &t.mandate)
            || self.events[&event.delivery].project.as_ref() != Some(&t.assignment.project)
            || (t.mandate.goal.scope == Scope::Write && !self.events[&event.delivery].allow_write)
        {
            return Err(Error::Forbidden);
        }
        let same_thread = self.source(&t.return_to)?.thread == event.thread;
        let priority = self.id();
        let t = self.edit(ticket)?;
        if !same_thread || !t.busy() && t.phase != Phase::Queued || !event.can_reply {
            t.return_to = event.delivery.clone();
        }
        t.push(
            event.delivery,
            event.actor,
            event.text,
            false,
            priority,
            now,
        );
        self.clear_reviews(ticket);
        Ok(())
    }
    pub(crate) fn clear_reviews(&mut self, ticket: Id) {
        let superseded = |effect: &Effect| {
            matches!(effect,
            Effect::WakeMain(MainTask::Review { ticket: t, .. }) if t.assignment.ticket == ticket)
        };
        self.effects.retain(|_, j| !superseded(&j.effect));
        self.held.retain(|id, e| {
            if superseded(e) {
                self.failures.remove(id);
                return false;
            }
            true
        });
        self.withdraw_replies(|_, target| target == Some(ticket));
    }

    // An outstanding post may have already reached the platform. Keep its
    // receipt path open but never allow another execution after withdrawal.
    pub(crate) fn withdraw_replies(&mut self, matches: impl Fn(&str, Option<Id>) -> bool) {
        let withdraw = |effect: &Effect| {
            matches!(effect,
            Effect::SendReply { delivery, ticket, .. } if matches(delivery,*ticket))
        };
        self.effects.retain(|_, job| {
            if !withdraw(&job.effect) {
                return true;
            }
            if job.lease.is_none() && !job.inspect {
                return false;
            }
            job.withdrawn = true;
            job.inspect = true;
            true
        });
        self.held.retain(|id, e| {
            if withdraw(e) {
                self.failures.remove(id);
                return false;
            }
            true
        });
    }

    pub(crate) fn link(&mut self, thread: String, ticket: Id, now: Time) -> Result<()> {
        if thread.trim().is_empty() {
            return Err(Error::Invalid("thread"));
        }
        if matches!(self.ticket(ticket)?.phase, Phase::Stopped | Phase::Stopping) {
            return Err(Error::Stale);
        }
        if self.links.get(&thread).is_some_and(|&old| old != ticket) {
            return Err(Error::Conflict);
        }
        self.links.insert(thread.clone(), ticket);
        // A follow-up may have arrived while the main session was deciding.
        let mut waiting = Vec::new();
        self.effects.retain(|_, j| {
            if let Effect::WakeMain(MainTask::Evaluate {
                requests,
                project: Some(_),
                ..
            }) = &j.effect
                && requests[0].thread == thread
                && !self.handed_back.contains(&requests[0].delivery)
            {
                waiting.extend(requests.clone());
                return false;
            }
            true
        });
        for e in waiting {
            self.append(ticket, e, now)?;
        }
        Ok(())
    }

    pub(crate) fn decide(
        &mut self,
        lease: &Lease,
        decision: Decision,
        now: Time,
    ) -> Result<Receipt> {
        let MainTask::Evaluate {
            requests,
            policy,
            project,
            allow_write,
        } = self.main_task(lease, now)?.clone()
        else {
            return Err(Error::Forbidden);
        };
        if self.policy().version != policy {
            return Err(Error::Stale);
        }
        let first = &requests[0];
        self.source(&first.delivery)?;
        self.effects.remove(&lease.effect);
        match decision {
            Decision::Dispatch { goal } => {
                if goal.objective.trim().is_empty()
                    || goal.acceptance.iter().any(|s| s.trim().is_empty())
                {
                    return Err(Error::Invalid("goal"));
                }
                if goal.scope == Scope::Write && !allow_write {
                    return Err(Error::Forbidden);
                }
                let mandate = Mandate {
                    actor: first.actor.clone(),
                    version: policy,
                    goal,
                    origin: first.delivery.clone(),
                };
                let project = project.ok_or(Error::Forbidden)?;
                if !self.policy().permits(&project, &mandate) || !first.addressed {
                    return Err(Error::Forbidden);
                }
                let ticket = self.id();
                self.tickets.insert(
                    ticket,
                    Ticket {
                        assignment: Assignment {
                            project,
                            ticket,
                            generation: 1,
                        },
                        mandate,
                        phase: Phase::Queued,
                        resources: None,
                        prior: Vec::new(),
                        returned: Default::default(),
                        return_to: first.delivery.clone(),
                        active: None,
                        submitted: None,
                        pending: Vec::new(),
                        history: Vec::new(),
                        report: None,
                        seq: 0,
                        consumed: 0,
                        revision: 0,
                        updated_at: now,
                        priority: ticket,
                    },
                );
                for e in &requests {
                    self.append(ticket, e.clone(), now)?;
                }
                // A handed-back input can start separate work without stealing the thread.
                if !self.links.contains_key(&first.thread) {
                    self.link(first.thread.clone(), ticket, now)?;
                }
                Ok(Receipt::Ticket(ticket))
            }
            Decision::Attach { ticket } => {
                if project.is_none() {
                    return Err(Error::Forbidden);
                }
                let target = self.ticket(ticket)?;
                if requests
                    .iter()
                    .any(|e| target.history.iter().any(|i| i.delivery == e.delivery))
                {
                    return Err(Error::Conflict);
                }
                for e in &requests {
                    self.append(ticket, e.clone(), now)?;
                }
                if !self.handed_back.contains(&first.delivery) {
                    self.link(first.thread.clone(), ticket, now)?;
                }
                Ok(Receipt::Ticket(ticket))
            }
            Decision::Answer { text } | Decision::Clarify { text } => {
                if requests.iter().any(|request| !request.can_reply) {
                    return Err(Error::Forbidden);
                }
                self.reply(first.delivery.clone(), text, None)
            }
            Decision::Ignore { reason } => {
                if reason.trim().is_empty() {
                    return Err(Error::Invalid("reason"));
                }
                self.ignored
                    .extend(requests.into_iter().map(|r| r.delivery));
                Ok(Receipt::Ignored)
            }
        }
    }
    pub(crate) fn main_reply(&mut self, lease: &Lease, text: String, now: Time) -> Result<Receipt> {
        let MainTask::Review { ticket, delivery } = self.main_task(lease, now)?.clone() else {
            return Err(Error::Forbidden);
        };
        let id = ticket.assignment.ticket;
        let t = self.ticket(id)?;
        if t.revision != ticket.revision {
            return Err(Error::Stale);
        }
        self.effects.remove(&lease.effect);
        self.reply(delivery, text, Some(id))
    }
}
