//! Public wire vocabulary. Times are host-supplied Unix milliseconds.
use crate::{Management, ReplyPurpose, ReportRoute};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub type Id = u64;
pub type Time = u64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ProjectGrant {
    /// Stable resource ID resolved by the host. Never a checkout path.
    pub id: String,
    /// Instance members permitted to request work on this project.
    pub actors: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Policy {
    /// Named dispatch grants. Only the trusted ingress adapter selects a target.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub targets: Vec<ProjectGrant>,
    /// Optional default grant for unqualified requests.
    pub project: Option<ProjectGrant>,
    pub version: u64,
    pub workers: u32,
    /// Installation-qualified identities supplied by a trusted adapter.
    pub actors: Vec<String>,
    pub paused: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Incoming {
    /// Host-resolved binding identity. Unknown names never fall back to the default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// Stable, installation-qualified delivery ID, also the return capability.
    pub delivery: String,
    pub thread: String,
    pub actor: String,
    pub text: String,
    pub addressed: bool,
    pub can_reply: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Goal {
    /// Optional short kebab-case task name. A display hint, never a path or repository.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_name: Option<String>,
    /// Short routing title in the requester's language. The original inputs carry the task.
    pub objective: String,
    /// Retained for existing mandates and host clients. The router need not invent criteria.
    #[serde(default)]
    #[schemars(skip)]
    pub acceptance: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Mandate {
    pub actor: String,
    pub version: u64,
    #[serde(deserialize_with = "stored_goal")]
    #[schemars(with = "Goal")]
    pub goal: Goal,
    pub origin: String,
}

// Older persisted mandates contain a scope. Keep live dispatch strict.
fn stored_goal<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Goal, D::Error> {
    let mut value = serde_json::Value::deserialize(d)?;
    if let Some(fields) = value.as_object_mut() {
        fields.remove("scope");
    }
    Goal::deserialize(value).map_err(serde::de::Error::custom)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Input {
    /// A host can withhold write tools when the entire batch is informational.
    #[serde(default)]
    pub report_only: bool,
    pub seq: u64,
    pub delivery: String,
    pub actor: String,
    pub text: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Assignment {
    pub project: String,
    pub ticket: Id,
    pub generation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Resources {
    pub session: String,
    /// Opaque references. A non-code application may omit these.
    pub workspace: Option<String>,
    pub baseline: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Run {
    pub instance: String,
    pub assignment: Assignment,
    pub session: String,
    /// The submit effect ID, mapped to the actual host turn by the adapter.
    pub turn: Id,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Decision {
    Dispatch { goal: Goal },
    Attach { ticket: Id },
    Clarify { text: String },
    Answer { text: String },
    Ignore { reason: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ReportKind {
    Progress,
    Question,
    Ready,
    Blocked,
    Failed,
    Dropped,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub kind: ReportKind,
    pub summary: String,
    #[serde(default)]
    pub evidence: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum Phase {
    Queued,
    Preparing,
    Submitting,
    Running,
    Stopping,
    Stopped,
    AwaitingAnswer,
    AwaitingReport,
    Ready,
    Blocked,
    Failed,
    Dropped,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct TicketView {
    pub assignment: Assignment,
    pub objective: String,
    pub phase: Phase,
    pub pending: usize,
    pub report: Option<Report>,
    pub revision: u64,
    pub updated_at: Time,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum MainTask {
    Evaluate {
        /// The host-authorized target for this batch. None allows conversation only.
        project: Option<String>,
        requests: Vec<Incoming>,
        policy: u64,
    },
    Review {
        ticket: TicketView,
        delivery: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WorkerContext {
    pub project: String,
    pub mandate: Mandate,
    pub inputs: Vec<Input>,
}

/// Only the host handles effects. Use (instance, effect ID) as the idempotency key.
impl WorkerContext {
    /// Informational inputs do not authorize work. Later turns of the same
    /// ticket are independent of this batch.
    pub fn report_only(&self) -> bool {
        self.inputs.iter().all(|input| input.report_only)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Effect {
    WakeMain(MainTask),
    PrepareAssignment {
        assignment: Assignment,
        mandate: Mandate,
    },
    SubmitInputs {
        run: Run,
        context: WorkerContext,
    },
    CancelExecution {
        assignment: Assignment,
        operation: Id,
    },
    SendReply {
        delivery: String,
        text: String,
        ticket: Option<Id>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub instance: String,
    pub effect: Id,
    pub epoch: u64,
    pub owner: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Mode {
    Execute,
    /// Look up the original operation. Never start new work in this mode.
    Inspect,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Claim {
    pub lease: Lease,
    pub until: Time,
    pub mode: Mode,
    pub effect: Effect,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum Authority {
    Host,
    Operator,
    Main(Lease),
    Worker(Run),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Prepared(Resources),
    Started,
    Cancelled,
    Sent {
        receipt: String,
    },
    /// A definite failure without outstanding execution.
    Failed {
        reason: String,
    },
    /// No side effect occurred. The next lease may execute.
    Absent {
        retry_after: Time,
    },
    /// Cannot establish whether execution occurred. Only inspect again.
    Unknown {
        inspect_after: Time,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum Command {
    /// Stage before acknowledging a connector. Confirm durably accepted inputs.
    Receive(Incoming),
    Confirm {
        delivery: String,
    },
    Revoke {
        delivery: String,
    },
    Link {
        thread: String,
        ticket: Id,
    },
    Decide(Decision),
    DecideAck {
        decision: Decision,
        text: String,
    },
    Acknowledge {
        delivery: String,
        text: String,
    },
    ReportTo {
        report: Report,
        route: ReportRoute,
    },
    ReplyTo {
        text: String,
        purpose: ReplyPurpose,
    },
    Manage {
        lease: Lease,
        owner: String,
        action: Management,
    },
    Signal {
        assignment: Assignment,
        #[serde(default)]
        report_only: bool,
        text: String,
    },
    Reply {
        text: String,
    },
    Report(Report),
    HandBack {
        seq: u64,
    },
    Observe {
        lease: Lease,
        outcome: Outcome,
    },
    Finish {
        run: Run,
        success: bool,
        consumed_through: u64,
    },
    Stop {
        ticket: Id,
    },
    Retry {
        ticket: Id,
    },
    Answer {
        ticket: Id,
        revision: u64,
        text: String,
    },
    Requeue {
        effect: Id,
    },
    SetPolicy(Policy),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Receipt {
    /// Audit-only receipt. The command API returns Error::Stale on replay.
    RejectedStale,
    Staged,
    Accepted,
    Ignored,
    Ticket(Id),
    Reply(Id),
    Recorded,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Audit {
    pub revision: u64,
    pub at: Time,
    pub action: String,
    pub request_id: Option<String>,
    pub receipt: Option<Receipt>,
    #[serde(default)]
    pub details: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub instance: String,
    pub revision: u64,
    pub policy: Policy,
    pub tickets: Vec<TicketView>,
    /// Reconcile these with the runtime after restart. They retain capacity.
    pub running: Vec<Run>,
    pub pending_effects: Vec<Id>,
    pub staged: Vec<String>,
    pub failed_effects: Vec<(Id, String)>,
}

/// Host-only assignment history. Resource references never enter model tool arguments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attempt {
    pub assignment: Assignment,
    pub resources: Option<Resources>,
    pub phase: Phase,
    pub report: Option<Report>,
    pub consumed_through: u64,
}
