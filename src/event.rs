use chrono::{DateTime, Timelike, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub const MAX_LINE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub id: String,
    pub source: String,
    pub session_id: String,
    pub seq: i64,
    pub ts: DateTime<Utc>,
    pub workspace: Option<String>,
    pub workspace_parent: Option<String>,
    pub role: Option<String>,
    pub kind: String,
    pub tool_name: Option<String>,
    pub tool_call_id: Option<String>,
    #[serde(default)]
    pub text: String,
    #[serde(default = "default_meta")]
    pub meta: Value,
}

fn default_meta() -> Value {
    Value::Object(Map::new())
}

pub fn parse_event(raw: &[u8]) -> Result<Event, String> {
    let ev: Event = serde_json::from_slice(raw).map_err(|err| err.to_string())?;
    // Chrono accepts leap seconds (second 60) which DuckDB rejects on read_json.
    if ev.ts.nanosecond() >= 1_000_000_000 {
        return Err("leap second timestamps are not supported".to_string());
    }
    Ok(ev)
}
