//! A host-driven engine for long-lived instance sessions.
//!
//! The application authenticates principals, runs models and owns the clock.
//! The engine owns admission, work allocation and durable effect semantics.
//! Calls are synchronous. Never hold a store transaction across a host call.
mod coordination;
pub use coordination::*;
mod intake;
mod model;
pub mod roles;
mod scheduler;
mod state;
mod store;
mod worker;

pub use model::*;
pub use state::State;
pub use store::*;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum Error {
    #[error("operation not authorized")]
    Forbidden,
    #[error("stale or superseded operation")]
    Stale,
    #[error("identifier or state conflict")]
    Conflict,
    #[error("awaiting host acknowledgement of this turn")]
    NotStarted,
    #[error("record not found")]
    NotFound,
    #[error("invalid {0}")]
    Invalid(&'static str),
    #[error("storage failure: {0}")]
    Storage(String),
    #[error("encoding failure: {0}")]
    Encoding(String),
}
pub type Result<T> = std::result::Result<T, Error>;
pub struct Engine<S> {
    store: S,
    instance: String,
}

impl<S: Store> Engine<S> {
    /// The initial policy is only used when the instance does not exist.
    pub fn open(mut store: S, instance: &str, initial: Policy) -> Result<Self> {
        if instance.trim().is_empty() {
            return Err(Error::Invalid("instance"));
        }
        initial.check()?;
        store.transact(instance, |s, _| {
            if s.policy.is_none() {
                s.policy = Some(initial);
                s.instance = instance.into();
            }
            if s.instance != instance {
                return Err(Error::Conflict);
            }
            s.policy().check()
        })?;
        Ok(Self {
            store,
            instance: instance.into(),
        })
    }

    pub fn into_store(self) -> S {
        self.store
    }

    /// Trusted host inspection only. For model reads use the scoped role methods.
    pub fn snapshot(&self) -> Result<Snapshot> {
        Ok(self.store.read(&self.instance)?.snapshot(&self.instance))
    }
    pub fn audit(&self, after: u64, limit: usize) -> Result<Vec<Audit>> {
        self.store.audit(&self.instance, after, limit)
    }
    pub fn attempts(&self, ticket: Id) -> Result<Vec<Attempt>> {
        let state = self.store.read(&self.instance)?;
        let t = state.ticket(ticket)?;
        let mut items = t.prior.clone();
        items.push(t.attempt());
        Ok(items)
    }
    pub fn reply_receipt(&self, effect: Id) -> Result<Option<String>> {
        Ok(self.store.read(&self.instance)?.sent.get(&effect).cloned())
    }
    pub fn main_context(&self, lease: &Lease, now: Time) -> Result<MainTask> {
        Ok(self
            .store
            .read(&self.instance)?
            .main_task(lease, now)?
            .clone())
    }
    /// Include all dispatch targets explicitly accessible to the verified owner.
    pub fn owner_tasks(&self, lease: &Lease, owner: &str, now: Time) -> Result<Vec<TicketView>> {
        let s = self.store.read(&self.instance)?;
        s.owner_request(lease, owner, now)?;
        Ok(s.tickets
            .values()
            .filter(|t| {
                s.policy()
                    .grant(&t.assignment.project)
                    .is_some_and(|g| g.actors.iter().any(|a| a == owner))
            })
            .map(state::Ticket::view)
            .collect())
    }
    pub fn main_tasks(&self, lease: &Lease, now: Time) -> Result<Vec<TicketView>> {
        let s = self.store.read(&self.instance)?;
        let target = match s.main_task(lease, now)? {
            MainTask::Evaluate { project, .. } => project.as_deref(),
            MainTask::Review { ticket, .. } => Some(ticket.assignment.project.as_str()),
        };
        Ok(s.tickets
            .values()
            .filter(|t| Some(t.assignment.project.as_str()) == target)
            .map(state::Ticket::view)
            .collect())
    }
    /// Read the scope of a current, prepared assignment, including after its
    /// run settles. The host must supply the actual worker session. This grants
    /// no run, report or delivery authority and does not resume scheduling.
    pub fn assignment_scope(&self, assignment: &Assignment, session: &str) -> Result<Scope> {
        let state = self.store.read(&self.instance)?;
        let ticket = state.ticket(assignment.ticket)?;
        if &ticket.assignment != assignment
            || matches!(
                ticket.phase,
                Phase::Stopping | Phase::Stopped | Phase::Dropped
            )
            || ticket.resources.as_ref().map(|r| r.session.as_str()) != Some(session)
        {
            return Err(Error::Stale);
        }
        if !state.policy().permits(&assignment.project, &ticket.mandate) {
            return Err(Error::Forbidden);
        }
        state.source(&ticket.mandate.origin)?;
        Ok(ticket.mandate.goal.scope)
    }

    pub fn worker_context(&self, run: &Run) -> Result<WorkerContext> {
        Ok(self.store.read(&self.instance)?.run(run)?.clone())
    }

    /// Earliest eligible deadline, or None if waiting for external input.
    /// Zero means immediately runnable. Recompute after every committed mutation.
    pub fn next_due(&self) -> Result<Option<Time>> {
        Ok(self.store.read(&self.instance)?.next_due())
    }

    /// Recheck immediately before an external operation. Hosts must also fence
    /// their own side effects against cancellation and expired ownership.
    pub fn check_execute(&self, lease: &Lease, now: Time) -> Result<()> {
        let state = self.store.read(&self.instance)?;
        let job = state.check_lease(lease, now)?;
        if job.inspect
            || (state.policy().paused && !matches!(job.effect, Effect::CancelExecution { .. }))
        {
            return Err(Error::Stale);
        }
        Ok(())
    }

    /// Claim one effect. Expired claims are always inspection-only.
    pub fn claim_due(&mut self, owner: &str, now: Time, lease_ms: Time) -> Result<Option<Claim>> {
        self.store.transact(&self.instance, |s, j| {
            let claim = s.claim(&self.instance, owner, now, lease_ms)?;
            if let Some(c) = &claim {
                s.revision += 1;
                j.append(&Audit {
                    revision: s.revision,
                    at: now,
                    action: "claim".into(),
                    request_id: None,
                    receipt: None,
                    details: format!("{}:{} {:?}", c.lease.effect, c.lease.epoch, c.mode),
                })?;
            }
            Ok(claim)
        })
    }

    /// Request IDs must be stable across retries and unique within the instance.
    /// Authority comes from the host, never from tool arguments.
    pub fn handle(
        &mut self,
        request_id: &str,
        authority: Authority,
        command: Command,
        now: Time,
    ) -> Result<Receipt> {
        if request_id.trim().is_empty() {
            return Err(Error::Invalid("request ID"));
        }
        let fingerprint = serde_json::to_string(&(&authority, &command))
            .map_err(|e| Error::Encoding(e.to_string()))?;
        let action = command.name();
        let details = match &authority {
            Authority::Worker(r) => format!(
                "ticket {} generation {} turn {} {}",
                r.assignment.ticket,
                r.assignment.generation,
                r.turn,
                command.details()
            ),
            _ => command.details(),
        };
        let receipt = self.store.transact(&self.instance, |s, j| {
            if let Some((previous, receipt)) = j.lookup(request_id)? {
                return if previous == fingerprint {
                    Ok(receipt)
                } else {
                    Err(Error::Conflict)
                };
            }
            // Late execution facts are evidence. Deduplicate them like any other
            // command but never reschedule work or update the current ticket.
            let late = match (&authority, &command) {
                (Authority::Worker(run), Command::Report(_) | Command::ReportTo { .. })
                | (Authority::Host, Command::Finish { run, .. }) => {
                    if let Some(job) = s.effects.get(&run.turn)
                        && matches!(&job.effect, Effect::SubmitInputs { run: submitted, .. } if submitted == run) {
                        return Err(Error::NotStarted);
                    }
                    matches!(s.run(run), Err(Error::Stale))
                }
                (Authority::Host, Command::Observe { lease, .. }) => {
                    s.check_lease(lease, now).is_err()
                }
                _ => false,
            };
            let result = if late {
                Receipt::RejectedStale
            } else {
                let result = match (authority, command) {
                    (Authority::Host, Command::Receive(e)) => s.receive(e),
                    (Authority::Host, Command::Confirm { delivery }) => s.confirm(&delivery, now),
                    (Authority::Host, Command::Revoke { delivery }) => s.revoke(&delivery, now),
                    (Authority::Host, Command::Link { thread, ticket }) => {
                        s.link(thread, ticket, now).map(|_| Receipt::Recorded)
                    }
                    (Authority::Operator, Command::Manage { lease, owner, action }) => {
                        s.manage(&lease, &owner, action, now)
                    }
                    (Authority::Host, Command::Signal { assignment, text, report_only }) => {
                        s.signal(&assignment, text, report_only, now)
                    }
                    (Authority::Main(key), Command::DecideAck { decision, text }) => {
                        s.accept_ack(&key, decision, text, now)
                    }
                    (Authority::Main(key), Command::ReplyTo { text, purpose }) => {
                        s.reply_to(&key, text, purpose, now)
                    }
                    (Authority::Worker(run), Command::Acknowledge { delivery, text }) => {
                        s.acknowledge(&run, delivery, text)
                    }
                    (Authority::Worker(run), Command::ReportTo { report, route }) => {
                        s.routed_report(&run, report, route, now)
                    }
                    (Authority::Main(key), Command::Decide(d)) => s.decide(&key, d, now),
                    (Authority::Main(key), Command::Reply { text }) => {
                        s.main_reply(&key, text, now)
                    }
                    (Authority::Worker(run), Command::Report(r)) => s.report(&run, r, now),
                    (Authority::Worker(run), Command::HandBack { seq }) => s.hand_back(&run, seq),
                    (Authority::Host, Command::Observe { lease, outcome }) => {
                        s.observe(&lease, outcome, now)
                    }
                    (
                        Authority::Host,
                        Command::Finish {
                            run,
                            success,
                            consumed_through,
                        },
                    ) => s.finish(&run, success, consumed_through, now),
                    (Authority::Operator, Command::Stop { ticket }) => s.stop(ticket, now),
                    (Authority::Operator, Command::Retry { ticket }) => s.retry(ticket, now),
                    (Authority::Operator, Command::Requeue { effect }) => s.requeue(effect),
                    (
                        Authority::Operator,
                        Command::Answer {
                            ticket,
                            revision,
                            text,
                        },
                    ) => s.answer(ticket, revision, text, now),
                    (Authority::Operator, Command::SetPolicy(policy)) => {
                        s.policy_change(policy, now)
                    }
                    _ => Err(Error::Forbidden),
                }?;
                s.schedule(now)?;
                result
            };
            s.revision += 1;
            j.remember(request_id, &fingerprint, &result)?;
            j.append(&Audit {
                revision: s.revision,
                at: now,
                action: action.into(),
                request_id: Some(request_id.into()),
                receipt: Some(result.clone()),
                details,
            })?;
            Ok(result)
        })?;
        match receipt {
            Receipt::RejectedStale => Err(Error::Stale),
            receipt => Ok(receipt),
        }
    }
}
impl Command {
    fn name(&self) -> &'static str {
        match self {
            Self::Receive(_) => "receive",
            Self::Confirm { .. } => "confirm",
            Self::Revoke { .. } => "revoke",
            Self::Link { .. } => "link",
            Self::Decide(_) => "decide",
            Self::DecideAck { .. } => "accept_ack",
            Self::Acknowledge { .. } => "acknowledge",
            Self::ReportTo { .. } => "report",
            Self::ReplyTo { .. } => "reply",
            Self::Manage { .. } => "manage",
            Self::Signal { .. } => "signal",
            Self::Reply { .. } => "reply",
            Self::Report(_) => "report",
            Self::HandBack { .. } => "hand_back",
            Self::Observe { .. } => "observe",
            Self::Finish { .. } => "finish",
            Self::Stop { .. } => "stop",
            Self::Retry { .. } => "retry",
            Self::Requeue { .. } => "requeue",
            Self::Answer { .. } => "answer",
            Self::SetPolicy(_) => "set_policy",
        }
    }
    fn details(&self) -> String {
        match self {
            Self::Observe { lease, .. } => format!("{}:{}", lease.effect, lease.epoch),
            Self::Finish { run, .. } => format!("turn {}", run.turn),
            Self::Retry { ticket }
            | Self::Stop { ticket }
            | Self::Answer { ticket, .. }
            | Self::Link { ticket, .. } => format!("ticket {ticket}"),
            Self::Signal { assignment, .. } => format!("ticket {}", assignment.ticket),
            Self::Manage { action, .. } => action.audit(),
            Self::Report(r) | Self::ReportTo { report: r, .. } => format!("{:?}", r.kind),
            _ => String::new(),
        }
    }
}
