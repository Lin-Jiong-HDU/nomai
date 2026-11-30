//! An optional task-list extension served over JSON-RPC and MCP stdio.
//! Run with `cargo run -p nomai-daemon --example task_rpc -- --config /path/to/config.toml`.

use std::{path::Path, sync::Arc};

use async_trait::async_trait;
use chrono::NaiveDate;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use ulid::Ulid;

use nomai_core::{Block, CoreError, Entry, EntryListQuery};
use nomai_daemon::{
    config::Config,
    daemon::Daemon,
    handlers::{block, entry, params::ulid_schema},
    rpc::RpcHandler,
};

const TASK_LIST_TAG: &str = "type:task-list";

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    #[default]
    Open,
    Done,
}

#[derive(Deserialize, Serialize)]
struct TaskAttrs {
    // Block IDs are derived and can change after reindexing.
    #[serde(rename = "task_id")]
    id: Ulid,
    status: Status,
    #[serde(skip_serializing_if = "Option::is_none")]
    due: Option<NaiveDate>,
    #[serde(skip_serializing_if = "Option::is_none")]
    entry_id: Option<Ulid>,
}

#[derive(Serialize)]
struct Task {
    id: Ulid,
    text: String,
    status: Status,
    due: Option<NaiveDate>,
    entry_id: Option<Ulid>,
}

impl Task {
    fn from_block(block: &Block) -> Result<Self, CoreError> {
        let attrs: TaskAttrs = parse(block.attrs.clone())?;
        Ok(Self {
            id: attrs.id,
            text: block.text.trim().to_owned(),
            status: attrs.status,
            due: attrs.due,
            entry_id: attrs.entry_id,
        })
    }

    fn attrs(&self) -> Value {
        json!(TaskAttrs {
            id: self.id,
            status: self.status,
            due: self.due,
            entry_id: self.entry_id,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTask {
    text: String,
    due: Option<NaiveDate>,
    entry_id: Option<Ulid>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskId {
    id: Ulid,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateTask {
    id: Ulid,
    text: Option<String>,
    status: Option<Status>,
    #[serde(default, deserialize_with = "nullable")]
    due: Option<Option<NaiveDate>>,
    #[serde(default, deserialize_with = "nullable")]
    entry_id: Option<Option<Ulid>>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskFilter {
    status: Option<Status>,
    entry_id: Option<Ulid>,
}

// An omitted patch field keeps its value. An explicit null clears it.
fn nullable<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<Option<T>>, D::Error> {
    Option::deserialize(deserializer).map(Some)
}

fn parse<T: DeserializeOwned>(value: Value) -> Result<T, CoreError> {
    serde_json::from_value(value).map_err(|err| CoreError::Validation(err.to_string()))
}

fn task_text(text: String) -> Result<String, CoreError> {
    let text = text.trim();
    if text.is_empty() {
        return Err(CoreError::Validation("task text must not be empty".into()));
    }
    Ok(text.to_owned())
}

async fn task_list(daemon: &Daemon) -> Result<Option<Entry>, CoreError> {
    let entries = daemon.entries().clone();
    let result = tokio::task::spawn_blocking(move || {
        entries.list(EntryListQuery {
            tag: Some(TASK_LIST_TAG.into()),
            include_blocks: Some(true),
            limit: 1,
            ..Default::default()
        })
    })
    .await
    .map_err(|err| CoreError::Config(format!("task list worker: {err}")))??;
    if result.total > 1 {
        return Err(CoreError::Conflict("more than one task list entry".into()));
    }
    Ok(result.items.into_iter().next())
}

fn find_task(list: Option<Entry>, id: Ulid) -> Result<Block, CoreError> {
    list.into_iter()
        .flat_map(|entry| entry.blocks)
        .find(|block| {
            block.r#type == "note"
                && block.attrs["task_id"].as_str().and_then(|s| s.parse().ok()) == Some(id)
        })
        .ok_or(CoreError::ResourceNotFound {
            resource: "task",
            id,
        })
}

async fn check_entry(daemon: &Daemon, id: Option<Ulid>) -> Result<(), CoreError> {
    if let Some(id) = id {
        entry::Get.call(daemon, json!({"id": id})).await?;
    }
    Ok(())
}

fn saved_task(result: Result<Value, CoreError>, task: Task) -> Result<Value, CoreError> {
    // The stock entry/block handlers embed after committing the content.
    if let Err(CoreError::Provider(err)) = &result {
        eprintln!("task {} saved, embedding failed: {}", task.id, err.message);
    } else {
        result?;
    }
    Ok(json!(task))
}

#[derive(Clone, Copy)]
enum TaskRpc {
    Create,
    Get,
    List,
    Update,
}

#[async_trait]
impl RpcHandler for TaskRpc {
    fn method(&self) -> &'static str {
        match self {
            Self::Create => "task.create",
            Self::Get => "task.get",
            Self::List => "task.list",
            Self::Update => "task.update",
        }
    }

    fn description(&self) -> &'static str {
        match self {
            Self::Create => "Record an open task, optionally with a due date and a related entry.",
            Self::Get => "Read a task by its stable task ID.",
            Self::List => "List tasks, optionally filtered by status or related entry ID.",
            Self::Update => {
                "Edit a task or change its status. Use null to clear its due date or related entry."
            }
        }
    }

    fn input_schema(&self) -> Option<Value> {
        let id = ulid_schema();
        let text = json!({"type": "string", "minLength": 1});
        let status = json!({"type": "string", "enum": ["open", "done"]});
        let due = json!({"type": "string", "format": "date"});
        let (properties, required): (Value, &[&str]) = match self {
            Self::Create => (json!({"text": text, "due": due, "entry_id": id}), &["text"]),
            Self::Get => (json!({"id": id}), &["id"]),
            Self::List => (json!({"status": status, "entry_id": id}), &[]),
            Self::Update => (
                json!({
                    "id": id, "text": text, "status": status,
                    "due": {"anyOf": [due, {"type": "null"}]},
                    "entry_id": {"anyOf": [id, {"type": "null"}]}
                }),
                &["id"],
            ),
        };
        Some(json!({
            "type": "object", "properties": properties, "required": required,
            "additionalProperties": false
        }))
    }

    fn is_mutating(&self) -> bool {
        matches!(self, Self::Create | Self::Update)
    }

    async fn call(&self, daemon: &Daemon, params: Value) -> Result<Value, CoreError> {
        match self {
            Self::Create => {
                let input: CreateTask = parse(params)?;
                let task = Task {
                    id: Ulid::new(),
                    text: task_text(input.text)?,
                    status: Status::Open,
                    due: input.due,
                    entry_id: input.entry_id,
                };
                check_entry(daemon, task.entry_id).await?;
                // The outer task handler already holds the daemon's mutation lock.
                // Call the stock handlers directly to reuse their persistence path.
                let result = match task_list(daemon).await? {
                    Some(list) => block::Append.call(daemon, json!({
                        "entry_id": list.id, "type": "note", "text": task.text, "attrs": task.attrs()
                    })).await,
                    None => entry::Create.call(daemon, json!({
                        "title": "Task list", "tags": [TASK_LIST_TAG],
                        "blocks": [{"type": "note", "text": task.text, "attrs": task.attrs()}]
                    })).await,
                };
                saved_task(result, task)
            }
            Self::Get => {
                let TaskId { id } = parse(params)?;
                let block = find_task(task_list(daemon).await?, id)?;
                Ok(json!(Task::from_block(&block)?))
            }
            Self::List => {
                let filter: TaskFilter = if params.is_null() {
                    TaskFilter::default()
                } else {
                    parse(params)?
                };
                let mut items = Vec::new();
                for block in task_list(daemon)
                    .await?
                    .into_iter()
                    .flat_map(|entry| entry.blocks)
                {
                    if block.r#type != "note" || block.attrs.get("task_id").is_none() {
                        continue;
                    }
                    let task = Task::from_block(&block)?;
                    if filter.status.is_none_or(|status| task.status == status)
                        && filter.entry_id.is_none_or(|id| task.entry_id == Some(id))
                    {
                        items.push(task);
                    }
                }
                Ok(json!({"items": items, "total": items.len()}))
            }
            Self::Update => {
                let input: UpdateTask = parse(params)?;
                let block = find_task(task_list(daemon).await?, input.id)?;
                let mut task = Task::from_block(&block)?;
                let text = input.text.map(task_text).transpose()?;
                if let Some(text) = &text {
                    task.text.clone_from(text);
                }
                if let Some(status) = input.status {
                    task.status = status;
                }
                if let Some(due) = input.due {
                    task.due = due;
                }
                if let Some(entry_id) = input.entry_id {
                    check_entry(daemon, entry_id).await?;
                    task.entry_id = entry_id;
                }
                let result = block::Update
                    .call(
                        daemon,
                        json!({
                            "id": block.id, "text": text, "attrs": task.attrs()
                        }),
                    )
                    .await;
                saved_task(result, task)
            }
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let config = match args.as_slice() {
        [] => Config::load()?,
        [flag, path] if flag == "--config" => Config::load_from(Path::new(path))?,
        _ => return Err("usage: task_rpc [--config PATH]".into()),
    };
    nomai_core::storage::init_sqlite_extensions();
    let mut daemon = Daemon::new(config).await?;
    for handler in [
        TaskRpc::Create,
        TaskRpc::Get,
        TaskRpc::List,
        TaskRpc::Update,
    ] {
        daemon.register_handler(Arc::new(handler));
    }
    daemon.run_stdio().await?;
    Ok(())
}
