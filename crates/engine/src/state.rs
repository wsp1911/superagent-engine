use crate::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Persisted by Store implementations. Only the engine mutates these fields.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct State {
    pub(crate) instance: String,
    pub(crate) policy: Option<Policy>,
    pub(crate) revision: u64,
    next: Id,
    pub(crate) events: BTreeMap<String, Entry>,
    pub(crate) tickets: BTreeMap<Id, Ticket>,
    pub(crate) links: BTreeMap<String, Id>,
    pub(crate) effects: BTreeMap<Id, Job>,
    #[serde(default)]
    pub(crate) failures: BTreeMap<Id, String>,
    #[serde(default)]
    pub(crate) held: BTreeMap<Id, Effect>,
    #[serde(default)]
    pub(crate) sent: BTreeMap<Id, String>,
    #[serde(default)]
    pub(crate) handed_back: BTreeSet<String>,
    #[serde(default)]
    pub(crate) acknowledgements: BTreeMap<String, Id>,
    #[serde(default)]
    pub(crate) questions: BTreeMap<Id, (String, String)>,
    #[serde(default)]
    pub(crate) reports: BTreeMap<Id, Vec<ReportRecord>>,
    #[serde(default)]
    pub(crate) ignored: BTreeSet<String>,
}
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Entry {
    pub incoming: Incoming,
    // Upper bound at admission. Policy changes may narrow this grant.
    pub project: Option<String>,
    pub allow_write: bool,
    pub confirmed: bool,
    pub revoked: bool,
}
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Job {
    pub effect: Effect,
    pub due: Time,
    pub epoch: u64,
    pub lease: Option<Lease>,
    pub inspect: bool,
    #[serde(default)]
    pub withdrawn: bool,
}
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Ticket {
    pub assignment: Assignment,
    pub mandate: Mandate,
    pub phase: Phase,
    pub resources: Option<Resources>,
    #[serde(default)]
    pub prior: Vec<Attempt>,
    #[serde(default)]
    pub returned: BTreeSet<u64>,
    pub return_to: String,
    pub pending: Vec<Input>,
    pub history: Vec<Input>,
    pub active: Option<(Run, WorkerContext)>,
    pub submitted: Option<Id>,
    pub report: Option<Report>,
    pub seq: u64,
    pub consumed: u64,
    pub revision: u64,
    pub updated_at: Time,
    pub priority: Id,
}
impl Ticket {
    pub fn attempt(&self) -> Attempt {
        Attempt {
            assignment: self.assignment.clone(),
            resources: self.resources.clone(),
            phase: self.phase.clone(),
            report: self.report.clone(),
            consumed_through: self.consumed,
        }
    }
    pub fn view(&self) -> TicketView {
        TicketView {
            assignment: self.assignment.clone(),
            objective: self.mandate.goal.objective.clone(),
            phase: self.phase.clone(),
            pending: self.pending.len(),
            report: self.report.clone(),
            revision: self.revision,
            updated_at: self.updated_at,
        }
    }
    pub fn busy(&self) -> bool {
        matches!(
            self.phase,
            Phase::Preparing | Phase::Submitting | Phase::Running | Phase::Stopping
        )
    }
    pub fn touch(&mut self, now: Time) {
        self.revision += 1;
        self.updated_at = now;
    }
    pub fn push(
        &mut self,
        delivery: String,
        actor: String,
        text: String,
        report_only: bool,
        priority: Id,
        now: Time,
    ) {
        self.seq += 1;
        let input = Input {
            report_only,
            seq: self.seq,
            delivery,
            actor,
            text,
        };
        self.history.push(input.clone());
        self.pending.push(input);
        if !self.busy() && self.phase != Phase::Queued {
            self.phase = Phase::Queued;
            self.priority = priority;
        }
        self.touch(now);
    }
}
impl Policy {
    pub(crate) fn check(&self) -> Result<()> {
        if self.version == 0 || self.workers == 0 || self.actors.iter().any(|a| a.trim().is_empty())
        {
            return Err(Error::Invalid("policy"));
        }
        let mut ids = std::collections::HashSet::new();
        for g in self.project.iter().chain(&self.targets) {
            if g.id.trim().is_empty()
                || !ids.insert(&g.id)
                || g.actors.iter().any(|a| a.trim().is_empty())
            {
                return Err(Error::Invalid("project grant"));
            }
        }
        Ok(())
    }
    pub fn grant(&self, id: &str) -> Option<&ProjectGrant> {
        self.project
            .iter()
            .chain(&self.targets)
            .find(|g| g.id == id)
    }
    pub fn grant_for(&self, actor: &str, target: Option<&str>) -> Option<&ProjectGrant> {
        let g = match target {
            Some(id) => self.targets.iter().find(|g| g.id == id),
            None => self.project.as_ref(),
        }?;
        (self.actors.iter().any(|a| a == actor) && g.actors.iter().any(|a| a == actor)).then_some(g)
    }
    pub(crate) fn permits(&self, project: &str, m: &Mandate) -> bool {
        self.actors.contains(&m.actor)
            && self.grant(project).is_some_and(|g| {
                g.actors.contains(&m.actor)
                    && (m.goal.scope == Scope::Read || self.allow_write && g.allow_write)
            })
    }
}
impl State {
    /// Storage adapters must reject damaged snapshots instead of initializing
    /// a new instance over a row whose policy or identity was lost.
    pub fn validate(&self, instance: &str) -> Result<()> {
        let invalid = || Error::Storage("invalid instance snapshot".into());
        if self.instance != instance || self.next == u64::MAX || self.revision == u64::MAX {
            return Err(invalid());
        }
        self.policy.as_ref().ok_or_else(invalid)?.check()?;
        for (&id, job) in &self.effects {
            if id > self.next
                || job.lease.as_ref().is_some_and(|l| {
                    l.instance != instance || l.effect != id || l.epoch != job.epoch
                })
                || matches!(&job.effect, Effect::WakeMain(MainTask::Evaluate{requests,..}) if requests.is_empty())
                || (job.withdrawn
                    && (!job.inspect || !matches!(job.effect, Effect::SendReply { .. })))
            {
                return Err(invalid());
            }
        }
        for (&id, t) in &self.tickets {
            if id > self.next
                || t.assignment.project.trim().is_empty()
                || id != t.assignment.ticket
                || t.consumed > t.seq
                || t.active.as_ref().is_some_and(|(r, ctx)| {
                    ctx.project != t.assignment.project
                        || r.instance != instance
                        || r.assignment != t.assignment
                })
                || (t.phase == Phase::Running && t.active.is_none())
                || !self.events.contains_key(&t.mandate.origin)
                || !self.events.contains_key(&t.return_to)
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
    pub(crate) fn policy(&self) -> &Policy {
        self.policy.as_ref().expect("initialized instance")
    }
    pub(crate) fn next_id(&self) -> Id {
        self.next + 1
    }
    pub(crate) fn id(&mut self) -> Id {
        self.next += 1;
        self.next
    }
    pub(crate) fn enqueue(&mut self, effect: Effect) -> Id {
        let id = self.id();
        self.effects.insert(
            id,
            Job {
                effect,
                due: 0,
                epoch: 0,
                lease: None,
                inspect: false,
                withdrawn: false,
            },
        );
        id
    }
    pub(crate) fn ticket(&self, id: Id) -> Result<&Ticket> {
        self.tickets.get(&id).ok_or(Error::NotFound)
    }
    pub(crate) fn edit(&mut self, id: Id) -> Result<&mut Ticket> {
        self.tickets.get_mut(&id).ok_or(Error::NotFound)
    }
    pub(crate) fn run(&self, run: &Run) -> Result<&WorkerContext> {
        let t = self.ticket(run.assignment.ticket)?;
        match &t.active {
            Some((r, context)) if r == run && t.phase == Phase::Running => Ok(context),
            _ => Err(Error::Stale),
        }
    }
    pub(crate) fn source(&self, id: &str) -> Result<&Incoming> {
        let e = self.events.get(id).ok_or(Error::NotFound)?;
        if e.revoked || !e.confirmed || !self.policy().actors.contains(&e.incoming.actor) {
            return Err(Error::Forbidden);
        }
        Ok(&e.incoming)
    }
    pub(crate) fn snapshot(&self, instance: &str) -> Snapshot {
        Snapshot {
            instance: instance.into(),
            revision: self.revision,
            policy: self.policy().clone(),
            tickets: self.tickets.values().map(Ticket::view).collect(),
            running: self
                .tickets
                .values()
                .filter_map(|t| t.active.as_ref().map(|(r, _)| r.clone()))
                .collect(),
            pending_effects: self.effects.keys().copied().collect(),
            staged: self
                .events
                .values()
                .filter(|e| !e.confirmed && !e.revoked)
                .map(|e| e.incoming.delivery.clone())
                .collect(),
            failed_effects: self.failures.iter().map(|(k, v)| (*k, v.clone())).collect(),
        }
    }
    pub(crate) fn reply(
        &mut self,
        delivery: String,
        text: String,
        ticket: Option<Id>,
    ) -> Result<Receipt> {
        if text.trim().is_empty() {
            return Err(Error::Invalid("empty reply"));
        }
        if !self.source(&delivery)?.can_reply {
            return Err(Error::Forbidden);
        }
        Ok(Receipt::Reply(self.enqueue(Effect::SendReply {
            delivery,
            text,
            ticket,
        })))
    }
}
