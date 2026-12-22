//! A live owner request authorizes scoped coordination, never a quoted actor or path.
use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Management {
    Note {
        ticket: Id,
        revision: u64,
        text: String,
    },
    RequestStatus {
        ticket: Id,
        revision: u64,
    },
    Retry {
        ticket: Id,
        revision: u64,
        #[serde(default)]
        fresh: bool,
    },
    Stop {
        ticket: Id,
        revision: u64,
    },
    Requeue {
        effect: Id,
    },
    Reassess {
        delivery: String,
    },
}
impl Management {
    pub(crate) fn audit(&self) -> String {
        match self {
            Self::Note { ticket, .. } => format!("note {ticket}"),
            Self::RequestStatus { ticket, .. } => format!("status {ticket}"),
            Self::Retry { ticket, fresh, .. } => format!("retry {ticket} fresh={fresh}"),
            Self::Stop { ticket, .. } => format!("stop {ticket}"),
            Self::Requeue { effect } => format!("requeue {effect}"),
            Self::Reassess { .. } => "reassess".into(),
        }
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReportRoute {
    pub reply_to_delivery: Option<String>,
    pub question_for_delivery: Option<String>,
    pub human_action: Option<String>,
    #[serde(default)]
    pub clear_question: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ReplyPurpose {
    Answer,
    Result,
    Attention,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReportRecord {
    pub generation: u64,
    pub at: Time,
    pub report: Report,
}

impl<S: Store> Engine<S> {
    pub fn owner_request(&self, lease: &Lease, owner: &str, now: Time) -> Result<()> {
        self.store
            .read(&self.instance)?
            .owner_request(lease, owner, now)
    }
    pub fn history(
        &self,
        lease: &Lease,
        owner: &str,
        ticket: Id,
        now: Time,
    ) -> Result<(Vec<Input>, Vec<ReportRecord>)> {
        let mut s = self.store.read(&self.instance)?;
        s.owner_request(lease, owner, now)?;
        let t = s.ticket(ticket)?;
        if s.policy()
            .grant(&t.assignment.project)
            .is_none_or(|g| !g.actors.iter().any(|a| a == owner))
        {
            return Err(Error::Forbidden);
        }
        Ok((
            t.history.clone(),
            s.reports.remove(&ticket).unwrap_or_default(),
        ))
    }
    pub fn ignored_inputs(&self, lease: &Lease, owner: &str, now: Time) -> Result<Vec<Incoming>> {
        let s = self.store.read(&self.instance)?;
        s.owner_request(lease, owner, now)?;
        Ok(s.ignored
            .iter()
            .filter_map(|id| s.source(id).ok().cloned())
            .collect())
    }
    pub fn review_question(&self, lease: &Lease, now: Time) -> Result<Option<String>> {
        let s = self.store.read(&self.instance)?;
        let MainTask::Review { ticket, delivery } = s.main_task(lease, now)? else {
            return Ok(None);
        };
        Ok(s.questions
            .get(&ticket.assignment.ticket)
            .filter(|(d, _)| d == delivery)
            .map(|(_, text)| text.clone()))
    }
    pub fn pending_question(&self, run: &Run) -> Result<Option<(String, String)>> {
        let s = self.store.read(&self.instance)?;
        s.run(run)?;
        Ok(s.questions.get(&run.assignment.ticket).cloned())
    }
}
impl State {
    pub(crate) fn owner_request(&self, lease: &Lease, owner: &str, now: Time) -> Result<()> {
        let MainTask::Evaluate {
            requests,
            project: Some(project),
            policy,
            ..
        } = self.main_task(lease, now)?
        else {
            return Err(Error::Forbidden);
        };
        if *policy != self.policy().version
            || self
                .policy()
                .grant_for(owner, None)
                .is_none_or(|p| p.id != *project)
            || !requests
                .iter()
                .all(|r| r.actor == owner && r.addressed && self.source(&r.delivery).is_ok())
        {
            return Err(Error::Forbidden);
        }
        Ok(())
    }

    pub(crate) fn manage(
        &mut self,
        key: &Lease,
        owner: &str,
        a: Management,
        now: Time,
    ) -> Result<Receipt> {
        self.owner_request(key, owner, now)?;
        let (id, revision) = match &a {
            Management::Requeue { effect } => return self.requeue(*effect),
            Management::Reassess { delivery } => {
                let e = self.source(delivery)?.clone();
                if !self.ignored.remove(delivery)
                    || self.links.contains_key(&e.thread)
                    || !e.addressed
                {
                    return Err(Error::Stale);
                }
                self.candidate(vec![e]);
                return Ok(Receipt::Accepted);
            }
            Management::Note {
                ticket, revision, ..
            }
            | Management::RequestStatus { ticket, revision }
            | Management::Retry {
                ticket, revision, ..
            }
            | Management::Stop { ticket, revision } => (*ticket, *revision),
        };
        let t = self.ticket(id)?;
        if t.revision != revision
            || self
                .policy()
                .grant(&t.assignment.project)
                .is_none_or(|g| !g.actors.iter().any(|a| a == owner))
        {
            return Err(Error::Stale);
        }
        let assignment = t.assignment.clone();
        let report_only = matches!(a, Management::RequestStatus { .. });
        let text = match a {
            Management::Stop { .. } => return self.stop(id, now),
            Management::Retry { fresh: true, .. } => return self.retry(id, now),
            Management::Retry { .. } => {
                if !matches!(
                    t.phase,
                    Phase::Failed | Phase::Blocked | Phase::AwaitingReport
                ) {
                    return Err(Error::Stale);
                }
                if t.resources.is_none() {
                    return self.retry(id, now);
                }
                "Resume in this worktree. Inspect existing changes and delivery first.".into()
            }
            Management::RequestStatus { .. } => {
                if t.phase != Phase::AwaitingReport {
                    return Ok(Receipt::Ignored);
                }
                "Status only. Report the current outcome and blockers without making changes."
                    .into()
            }
            Management::Note { text, .. } if !text.trim().is_empty() => {
                format!("Context only, no new authority: {text}")
            }
            _ => return Err(Error::Invalid("management action or state")),
        };
        self.signal(&assignment, text, report_only, now)
    }
    pub(crate) fn signal(
        &mut self,
        a: &Assignment,
        text: String,
        report_only: bool,
        now: Time,
    ) -> Result<Receipt> {
        let t = self.ticket(a.ticket)?;
        if &t.assignment != a
            || matches!(t.phase, Phase::Stopping | Phase::Stopped | Phase::Dropped)
            || text.trim().is_empty()
        {
            return Err(Error::Stale);
        }
        if self.policy().paused || !self.policy().permits(&a.project, &t.mandate) {
            return Err(Error::Forbidden);
        }
        self.source(&t.mandate.origin)?;
        let priority = self.id();
        let t = self.edit(a.ticket)?;
        if !t.busy() {
            t.report = None;
        }
        t.push(
            t.mandate.origin.clone(),
            "coordinator".into(),
            text,
            report_only,
            priority,
            now,
        );
        self.clear_reviews(a.ticket);
        Ok(Receipt::Ticket(a.ticket))
    }
    fn ack_once(&mut self, id: Id, delivery: String, text: String) -> Result<Receipt> {
        if let Some(&op) = self.acknowledgements.get(&delivery) {
            return Ok(Receipt::Reply(op));
        }
        let result = self.reply(delivery.clone(), text, Some(id))?;
        if let Receipt::Reply(op) = result {
            self.acknowledgements.insert(delivery, op);
        }
        Ok(result)
    }
    pub(crate) fn accept_ack(
        &mut self,
        key: &Lease,
        d: Decision,
        text: String,
        now: Time,
    ) -> Result<Receipt> {
        let MainTask::Evaluate { requests, .. } = self.main_task(key, now)? else {
            return Err(Error::Forbidden);
        };
        let target = requests[0].clone();
        if !matches!(d, Decision::Dispatch { .. } | Decision::Attach { .. }) {
            return Err(Error::Invalid("acknowledgement"));
        }
        let receipt = self.decide(key, d, now)?;
        if target.can_reply
            && let Receipt::Ticket(id) = receipt
        {
            self.ack_once(id, target.delivery, text)?;
        }
        Ok(receipt)
    }
    fn target(&self, run: &Run, delivery: &str) -> Result<()> {
        self.run(run)?;
        let t = self.ticket(run.assignment.ticket)?;
        if !t.history.iter().any(|i| {
            i.delivery == delivery
                && !t.returned.contains(&i.seq)
                && i.actor != "coordinator"
                && i.actor != "operator"
        }) || !self.source(delivery)?.can_reply
        {
            return Err(Error::Forbidden);
        }
        Ok(())
    }
    pub(crate) fn acknowledge(
        &mut self,
        run: &Run,
        delivery: String,
        text: String,
    ) -> Result<Receipt> {
        self.target(run, &delivery)?;
        self.ack_once(run.assignment.ticket, delivery, text)
    }
    pub(crate) fn routed_report(
        &mut self,
        run: &Run,
        report: Report,
        route: ReportRoute,
        now: Time,
    ) -> Result<Receipt> {
        let id = run.assignment.ticket;
        self.run(run)?;
        if route.reply_to_delivery.is_some() && route.question_for_delivery.is_some()
            || route.clear_question && route.human_action.is_some()
        {
            return Err(Error::Invalid("ambiguous report target"));
        }
        if route.human_action.is_some()
            && matches!(report.kind, ReportKind::Ready | ReportKind::Dropped)
        {
            return Err(Error::Invalid("final report with outstanding question"));
        }
        let target = route.question_for_delivery.or(route.reply_to_delivery);
        if let Some(d) = &target {
            self.target(run, d)?;
        }
        if let Some(question) = route.human_action {
            if question.trim().is_empty() {
                return Err(Error::Invalid("question"));
            }
            let d = target
                .clone()
                .unwrap_or_else(|| self.tickets[&id].return_to.clone());
            self.target(run, &d)?;
            if report.kind == ReportKind::Progress
                && self.questions.get(&id) != Some(&(d.clone(), question.clone()))
            {
                self.reply(d.clone(), question.clone(), Some(id))?;
            }
            self.edit(id)?.return_to = d.clone();
            self.questions.insert(id, (d, question));
        } else if route.clear_question
            || matches!(report.kind, ReportKind::Ready | ReportKind::Dropped)
        {
            self.questions.remove(&id);
        }
        if let Some(d) = target {
            self.edit(id)?.return_to = d;
        }
        self.report(run, report, now)
    }
    pub(crate) fn reply_to(
        &mut self,
        key: &Lease,
        text: String,
        purpose: ReplyPurpose,
        now: Time,
    ) -> Result<Receipt> {
        let MainTask::Review { ticket, delivery } = self.main_task(key, now)?.clone() else {
            return Err(Error::Forbidden);
        };
        let id = ticket.assignment.ticket;
        let t = self.ticket(id)?;
        if ticket.revision != t.revision {
            return Err(Error::Stale);
        }
        let dest = match purpose {
            ReplyPurpose::Answer => delivery,
            ReplyPurpose::Attention
                if matches!(
                    t.phase,
                    Phase::AwaitingAnswer | Phase::Blocked | Phase::Failed | Phase::AwaitingReport
                ) =>
            {
                delivery
            }
            ReplyPurpose::Result if t.phase == Phase::Ready => t.mandate.origin.clone(),
            _ => return Err(Error::Invalid("reply purpose")),
        };
        self.effects.remove(&key.effect);
        self.reply(dest, text, Some(id))
    }
}
