//! Tool schemas and a strict dispatch boundary. Never deserialize Authority from a model.
use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
pub const MAIN_PROMPT: &str = include_str!("../prompts/orchestrator.md");
pub const WORKER_PROMPT: &str = include_str!("../prompts/worker.md");
#[derive(Serialize)]
pub struct Tool {
    pub name: &'static str,
    pub description: &'static str,
    pub parameters: schemars::Schema,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Empty {}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Reply {
    text: String,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct HandBack {
    seq: u64,
}

fn tool<T: JsonSchema>(name: &'static str, description: &'static str) -> Tool {
    Tool {
        name,
        description,
        parameters: schemars::schema_for!(T),
    }
}
pub fn main_tools() -> Vec<Tool> {
    vec![
        tool::<Empty>("OrchestratorContext", "Read this evaluation or review."),
        tool::<Empty>(
            "OrchestratorTasks",
            "Read task summaries in this instance audience.",
        ),
        tool::<Decision>(
            "OrchestratorDecide",
            "Make one routing decision for this evaluation.",
        ),
        tool::<Reply>(
            "OrchestratorReply",
            "Return this review to its authorized origin.",
        ),
    ]
}
pub fn worker_tools() -> Vec<Tool> {
    vec![
        tool::<Empty>(
            "AssignmentContext",
            "Read the assigned goal and inputs for this turn.",
        ),
        tool::<Report>(
            "AssignmentReport",
            "Record progress or propose a final report.",
        ),
        tool::<HandBack>(
            "AssignmentHandBack",
            "Return an out-of-scope supplement by input sequence.",
        ),
    ]
}
fn parse<T: serde::de::DeserializeOwned>(input: Value) -> Result<T> {
    serde_json::from_value(input).map_err(|e| Error::Encoding(e.to_string()))
}
fn output<T: Serialize>(result: T) -> Result<Value> {
    serde_json::to_value(result).map_err(|e| Error::Encoding(e.to_string()))
}
pub fn call<S: Store>(
    engine: &mut Engine<S>,
    auth: Authority,
    request_id: &str,
    name: &str,
    input: Value,
    now: Time,
) -> Result<Value> {
    let command = match (&auth, name) {
        (Authority::Main(key), "OrchestratorContext") => {
            parse::<Empty>(input)?;
            return output(engine.main_context(key, now)?);
        }
        (Authority::Main(key), "OrchestratorTasks") => {
            parse::<Empty>(input)?;
            return output(engine.main_tasks(key, now)?);
        }
        (Authority::Worker(run), "AssignmentContext") => {
            parse::<Empty>(input)?;
            return output(engine.worker_context(run)?);
        }
        (Authority::Main(_), "OrchestratorDecide") => Command::Decide(parse(input)?),
        (Authority::Main(_), "OrchestratorReply") => Command::Reply {
            text: parse::<Reply>(input)?.text,
        },
        (Authority::Worker(_), "AssignmentReport") => Command::Report(parse(input)?),
        (Authority::Worker(_), "AssignmentHandBack") => Command::HandBack {
            seq: parse::<HandBack>(input)?.seq,
        },
        _ => return Err(Error::Forbidden),
    };
    output(engine.handle(request_id, auth, command, now)?)
}
