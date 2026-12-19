//! Core implementation for the `bobr-task` command.

mod config;
mod rpc;
mod systemd;
mod task;

use anyhow::{Context, Result, anyhow, bail};
use config::{Config, validate_session_id, worker_base_path};
use rpc::{RpcClient, TurnComplete};
use serde::Serialize;
use std::collections::HashMap;
use std::env;
use std::ffi::OsString;
use std::fs;
use std::os::unix::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, ExitStatus};
use systemd::Systemd;
use task::{TaskRecord, TaskResult, TaskStore, command_unit, runtime_name, task_label};

/// Environment variable installed by ZeroClaw's shell tool for the active
/// coordinator session.
pub const ZEROCLAW_SESSION_ID: &str = "ZEROCLAW_SESSION_ID";
/// Task selected by the launcher for a worker session.
pub const BOBR_TASK_ID: &str = "BOBR_TASK_ID";

#[derive(Debug, Serialize)]
struct StartOutput<'a> {
    task_id: &'a str,
    state: &'static str,
    turn: u32,
}

#[derive(Debug, Serialize)]
struct StatusOutput<'a> {
    task_id: &'a str,
    state: String,
    controller_unit: &'a str,
    worker_session_id: Option<&'a str>,
    turn: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_state: Option<String>,
}

#[derive(Debug, Serialize)]
struct CancelOutput<'a> {
    task_id: &'a str,
    state: &'static str,
    turn: u32,
    current_cleared: bool,
}

#[derive(Debug, Serialize)]
struct CleanupOutput {
    trashed: Vec<String>,
    skipped_active: Vec<String>,
    skipped_incompatible: usize,
    skipped_invalid: Vec<String>,
    failed: Vec<CleanupFailure>,
    current_cleared: bool,
}

#[derive(Debug, Serialize)]
struct CleanupFailure {
    task_id: String,
    error: String,
}

enum CleanupTaskOutcome {
    Trashed { current_cleared: bool },
    Active,
}

#[derive(Debug, Serialize)]
struct HistoryOutput<'a> {
    task_id: &'a str,
    current_turn: u32,
    results: Vec<TaskResult>,
}

#[derive(Debug, Serialize)]
struct TaskSummary {
    task_id: String,
    label: String,
    state: String,
    turn: u32,
    last_used_unix_ms: u128,
    current: bool,
}

#[derive(Debug, Serialize)]
struct ListOutput {
    current_task_id: Option<String>,
    skipped_incompatible: usize,
    skipped_invalid: Vec<String>,
    tasks: Vec<TaskSummary>,
}

#[derive(Debug, Serialize)]
struct CurrentOutput {
    task: Option<TaskSummary>,
}

/// Start a task from the current ZeroClaw coordinator session.
pub async fn start(label: &str, request_file: &Path) -> Result<()> {
    let config = Config::from_env()?;
    let coordinator_session_id = coordinator_session_id()?;
    let coordinator_workspace = env::current_dir().context("resolve coordinator workspace")?;
    let request = take_request(&coordinator_workspace, request_file)?;
    let worker_base_path = worker_base_path()?;

    let store = TaskStore::new(&config.task_root)?;
    let _coordinator_lock = store.lock_coordinator(&coordinator_session_id)?;
    let record = store.create(label, &coordinator_session_id, &request)?;
    if let Err(error) = store.set_current(&coordinator_session_id, Some(&record.id)) {
        store.write_result(&TaskResult::failed(
            &record,
            format!("failed to select new task: {error:#}"),
        ))?;
        return Err(error);
    }
    let systemd = Systemd::new(&config);

    if let Err(error) = systemd
        .start_controller(
            &record,
            &env::current_exe().context("locate bobr-task executable")?,
            &worker_base_path,
        )
        .await
    {
        let result = TaskResult::failed(&record, format!("failed to start controller: {error:#}"));
        let result_write = store.write_result(&result);
        let current_clear = store.clear_current_if(&coordinator_session_id, &record.id);
        result_write?;
        current_clear?;
        return Err(error);
    }

    print_json(&StartOutput {
        task_id: &record.id,
        state: "started",
        turn: record.current_turn,
    })
}

/// Continue a completed task in its existing worker session and workspace.
pub async fn continue_task(task_ref: &str, request_file: &Path) -> Result<()> {
    let config = Config::from_env()?;
    let coordinator_session_id = coordinator_session_id()?;
    let coordinator_workspace = env::current_dir().context("resolve coordinator workspace")?;
    let request = take_request(&coordinator_workspace, request_file)?;
    let worker_base_path = worker_base_path()?;
    let store = TaskStore::new(&config.task_root)?;
    let _coordinator_lock = store.lock_coordinator(&coordinator_session_id)?;
    let mut record = resolve_owned_task(&store, &coordinator_session_id, task_ref)?;
    let task_id = record.id.clone();
    let _task_lock = store.lock_task(&task_id)?;
    record = store.read_record(&task_id)?;
    let previous = store.read_result(&record)?.ok_or_else(|| {
        anyhow!(
            "task '{task_id}' turn {} is still active",
            record.current_turn
        )
    })?;
    if previous.outcome == "cancelled" {
        bail!("cancelled task '{task_id}' cannot be continued");
    }
    let worker_session_id = record
        .worker_session_id
        .as_deref()
        .ok_or_else(|| anyhow!("task '{task_id}' has no worker session"))?;
    let systemd = Systemd::new(&config);
    if systemd.unit_is_active(&record.controller_unit).await?
        || systemd.unit_is_active(&command_unit(&task_id)).await?
    {
        bail!("task '{task_id}' still has an active unit");
    }
    let mut rpc = RpcClient::connect(&config.rpc_socket, HashMap::new()).await?;
    let worker_state = rpc
        .session_state(worker_session_id)
        .await
        .with_context(|| format!("worker session '{worker_session_id}' is unavailable"))?;
    if worker_state != "idle" {
        bail!("worker session '{worker_session_id}' is {worker_state}, not idle");
    }

    record.current_turn = record
        .current_turn
        .checked_add(1)
        .context("task turn counter overflow")?;
    record.request = request;
    store.set_current(&coordinator_session_id, Some(&task_id))?;
    store.touch_record(&mut record)?;

    if let Err(error) = systemd
        .start_controller(
            &record,
            &env::current_exe().context("locate bobr-task executable")?,
            &worker_base_path,
        )
        .await
    {
        let result = TaskResult::failed(&record, format!("failed to start controller: {error:#}"));
        store.write_result(&result)?;
        return Err(error);
    }

    print_json(&StartOutput {
        task_id: &record.id,
        state: "started",
        turn: record.current_turn,
    })
}

/// List tasks owned by the current coordinator dialog.
pub async fn list() -> Result<()> {
    let config = Config::from_env()?;
    let coordinator_session_id = coordinator_session_id()?;
    let store = TaskStore::new(&config.task_root)?;
    let current_task_id = store.read_current(&coordinator_session_id)?;
    let listed = store.list_records(&coordinator_session_id)?;
    let systemd = Systemd::new(&config);
    let mut tasks = Vec::with_capacity(listed.records.len());
    for record in listed.records {
        tasks.push(summarize_task(&store, &systemd, record, current_task_id.as_deref()).await?);
    }
    print_json(&ListOutput {
        current_task_id,
        skipped_incompatible: listed.skipped_incompatible,
        skipped_invalid: listed.skipped_invalid,
        tasks,
    })
}

/// Report the task selected for the current coordinator dialog.
pub async fn current() -> Result<()> {
    let config = Config::from_env()?;
    let coordinator_session_id = coordinator_session_id()?;
    let store = TaskStore::new(&config.task_root)?;
    let Some(task_id) = store.read_current(&coordinator_session_id)? else {
        return print_json(&CurrentOutput { task: None });
    };
    let record = resolve_owned_task(&store, &coordinator_session_id, &task_id)?;
    let summary = summarize_task(&store, &Systemd::new(&config), record, Some(&task_id)).await?;
    print_json(&CurrentOutput {
        task: Some(summary),
    })
}

/// Select an existing non-cancelled task for the current coordinator dialog.
pub async fn select(task_id: &str) -> Result<()> {
    if task_id == "current" {
        bail!("select requires an exact task ID");
    }
    let config = Config::from_env()?;
    let coordinator_session_id = coordinator_session_id()?;
    let store = TaskStore::new(&config.task_root)?;
    let _coordinator_lock = store.lock_coordinator(&coordinator_session_id)?;
    let mut record = resolve_owned_task(&store, &coordinator_session_id, task_id)?;
    let _task_lock = store.lock_task(&record.id)?;
    record = store.read_record(&record.id)?;
    if store
        .read_result(&record)?
        .is_some_and(|result| result.outcome == "cancelled")
    {
        bail!("cancelled task '{}' cannot be selected", record.id);
    }
    store.touch_record(&mut record)?;
    store.set_current(&coordinator_session_id, Some(&record.id))?;
    drop(_task_lock);
    drop(_coordinator_lock);
    let summary = summarize_task(&store, &Systemd::new(&config), record, Some(task_id)).await?;
    print_json(&summary)
}

/// Report task state using its result, user unit, and worker session.
pub async fn status(task_ref: &str) -> Result<()> {
    let config = Config::from_env()?;
    let coordinator_session_id = coordinator_session_id()?;
    let store = TaskStore::new(&config.task_root)?;
    let record = resolve_owned_task(&store, &coordinator_session_id, task_ref)?;
    let task_id = &record.id;

    if let Some(result) = store.read_result(&record)? {
        return print_json(&StatusOutput {
            task_id,
            state: result.outcome,
            controller_unit: &record.controller_unit,
            worker_session_id: record.worker_session_id.as_deref(),
            turn: record.current_turn,
            worker_state: None,
        });
    }

    let systemd = Systemd::new(&config);
    let unit_state = systemd.unit_state(&record.controller_unit).await?;
    let worker_state = if let Some(session_id) = record.worker_session_id.as_deref() {
        match RpcClient::connect(&config.rpc_socket, HashMap::new()).await {
            Ok(mut rpc) => rpc.session_state(session_id).await.ok(),
            Err(_) => None,
        }
    } else {
        None
    };

    print_json(&StatusOutput {
        task_id,
        state: unit_state,
        controller_unit: &record.controller_unit,
        worker_session_id: record.worker_session_id.as_deref(),
        turn: record.current_turn,
        worker_state,
    })
}

/// Print the terminal worker result.
pub fn result(task_ref: &str) -> Result<()> {
    let config = Config::from_env()?;
    let coordinator_session_id = coordinator_session_id()?;
    let store = TaskStore::new(&config.task_root)?;
    let record = resolve_owned_task(&store, &coordinator_session_id, task_ref)?;
    let task_id = &record.id;
    let result = store.read_result(&record)?.ok_or_else(|| {
        anyhow!(
            "task '{task_id}' turn {} is still active",
            record.current_turn
        )
    })?;
    print_json(&result)
}

/// Print all completed turn results in order.
pub fn history(task_ref: &str) -> Result<()> {
    let config = Config::from_env()?;
    let coordinator_session_id = coordinator_session_id()?;
    let store = TaskStore::new(&config.task_root)?;
    let record = resolve_owned_task(&store, &coordinator_session_id, task_ref)?;
    print_json(&HistoryOutput {
        task_id: &record.id,
        current_turn: record.current_turn,
        results: store.read_results(&record)?,
    })
}

/// Cancel the active command, worker turn, and controller, in that order.
pub async fn cancel(task_ref: &str) -> Result<()> {
    let config = Config::from_env()?;
    let coordinator_session_id = coordinator_session_id()?;
    let store = TaskStore::new(&config.task_root)?;
    let initial_record = resolve_owned_task(&store, &coordinator_session_id, task_ref)?;
    let task_id = initial_record.id;
    let _task_lock = store.lock_task(&task_id)?;
    let record = store.read_record(&task_id)?;

    if let Some(result) = store.read_result(&record)? {
        drop(_task_lock);
        let current_cleared = clear_cancelled_current(&store, &record, &result)?;
        return print_json(&CancelOutput {
            task_id: &task_id,
            state: "finished",
            turn: record.current_turn,
            current_cleared,
        });
    }

    let systemd = Systemd::new(&config);
    systemd.stop_unit(&command_unit(&task_id)).await?;

    if let Some(session_id) = record.worker_session_id.as_deref() {
        let mut rpc = RpcClient::connect(&config.rpc_socket, HashMap::new()).await?;
        rpc.session_abort(session_id).await?;
    }

    systemd.stop_unit(&record.controller_unit).await?;
    if let Some(result) = store.read_result(&record)? {
        drop(_task_lock);
        let current_cleared = clear_cancelled_current(&store, &record, &result)?;
        return print_json(&CancelOutput {
            task_id: &task_id,
            state: "finished",
            turn: record.current_turn,
            current_cleared,
        });
    }
    let result = TaskResult::cancelled(&record);
    store.write_result(&result)?;
    drop(_task_lock);
    let current_cleared = clear_cancelled_current(&store, &record, &result)?;

    print_json(&CancelOutput {
        task_id: &task_id,
        state: "cancelled",
        turn: record.current_turn,
        current_cleared,
    })
}

/// Move terminal tasks to trash after deleting their worker sessions.
pub async fn cleanup(task_ref: &str) -> Result<()> {
    let config = Config::from_env()?;
    let coordinator_session_id = coordinator_session_id()?;
    let store = TaskStore::new(&config.task_root)?;
    let _coordinator_lock = store.lock_coordinator(&coordinator_session_id)?;
    let listed = if task_ref == "all" {
        store.list_records(&coordinator_session_id)?
    } else {
        task::TaskRecords {
            records: vec![resolve_owned_task(
                &store,
                &coordinator_session_id,
                task_ref,
            )?],
            skipped_incompatible: 0,
            skipped_invalid: Vec::new(),
        }
    };
    let all = task_ref == "all";
    let systemd = Systemd::new(&config);
    let mut output = CleanupOutput {
        trashed: Vec::new(),
        skipped_active: Vec::new(),
        skipped_incompatible: listed.skipped_incompatible,
        skipped_invalid: listed.skipped_invalid,
        failed: Vec::new(),
        current_cleared: false,
    };

    for initial_record in listed.records {
        let task_id = initial_record.id;
        match cleanup_task(&config, &store, &systemd, &coordinator_session_id, &task_id).await {
            Ok(CleanupTaskOutcome::Trashed { current_cleared }) => {
                output.current_cleared |= current_cleared;
                output.trashed.push(task_id);
            }
            Ok(CleanupTaskOutcome::Active) if all => output.skipped_active.push(task_id),
            Ok(CleanupTaskOutcome::Active) => bail!("task '{task_id}' is still active"),
            Err(error) if all => output.failed.push(CleanupFailure {
                task_id,
                error: format!("{error:#}"),
            }),
            Err(error) => return Err(error),
        }
    }

    print_json(&output)
}

async fn cleanup_task(
    config: &Config,
    store: &TaskStore,
    systemd: &Systemd,
    coordinator_session_id: &str,
    task_id: &str,
) -> Result<CleanupTaskOutcome> {
    let _task_lock = store.lock_task(task_id)?;
    let record = store.read_record(task_id)?;
    if store.read_result(&record)?.is_none()
        || systemd.unit_is_active(&record.controller_unit).await?
        || systemd.unit_is_active(&command_unit(task_id)).await?
    {
        return Ok(CleanupTaskOutcome::Active);
    }

    if let Some(session_id) = record.worker_session_id.as_deref() {
        let mut rpc = RpcClient::connect(&config.rpc_socket, HashMap::new()).await?;
        rpc.session_delete(session_id)
            .await
            .with_context(|| format!("delete worker session '{session_id}'"))?;
    }
    store.trash_task(task_id)?;
    let current_cleared = store.clear_current_if(coordinator_session_id, task_id)?;
    Ok(CleanupTaskOutcome::Trashed { current_cleared })
}

/// Run one long-lived command in the current task's transient command unit.
pub async fn run(command: &[OsString]) -> Result<ExitStatus> {
    let config = Config::from_env()?;
    let task_id = env::var(BOBR_TASK_ID)
        .context("BOBR_TASK_ID is not set; run bobr-task run from a worker session")?;
    let store = TaskStore::new(&config.task_root)?;
    store.read_record(&task_id)?;
    let workspace = task_workspace(&store, &task_id)?;
    let working_directory = task_working_directory(&workspace)?;
    let path = env::var("PATH").context("PATH is not set")?;

    Systemd::new(&config)
        .run_command(
            &task_id,
            &env::current_exe().context("locate bobr-task executable")?,
            &workspace,
            &working_directory,
            &path,
            command,
        )
        .await
}

/// Replace the transient command unit's main process with the requested
/// command. This is an internal entry point used only by `bobr-task run`.
pub fn exec(task_id: &str, command: &[OsString]) -> Result<()> {
    let config = Config::from_env()?;
    let store = TaskStore::new(&config.task_root)?;
    store.read_record(task_id)?;
    let workspace = task_workspace(&store, task_id)?;
    task_working_directory(&workspace)?;
    if env::var(BOBR_TASK_ID).as_deref() != Ok(task_id) {
        bail!("BOBR_TASK_ID does not match task '{task_id}'");
    }
    let program = command.first().context("command must not be empty")?;
    let error = Command::new(program).args(&command[1..]).exec();
    Err(error).with_context(|| format!("execute '{}'", program.to_string_lossy()))
}

/// Run the long-lived worker controller. This is an internal command started
/// by `systemd-run --user`.
pub async fn controller(task_id: &str) -> Result<()> {
    let config = Config::from_env()?;
    let store = TaskStore::new(&config.task_root)?;
    let turn = controller_inner(&config, &store, task_id).await;
    match turn {
        Ok(turn) => {
            let record = store.read_record(task_id)?;
            let result = TaskResult::from_turn(&record, turn);
            let result = finish_controller_result(&store, task_id, result)?;
            clear_cancelled_current(&store, &record, &result)?;
            if result.outcome == "failed" {
                bail!("worker turn failed: {}", result.content);
            }
            Ok(())
        }
        Err(error) => {
            let record = store.read_record(task_id)?;
            let result = finish_controller_result(
                &store,
                task_id,
                TaskResult::failed(&record, format!("{error:#}")),
            )?;
            clear_cancelled_current(&store, &record, &result)?;
            Err(error)
        }
    }
}

fn finish_controller_result(
    store: &TaskStore,
    task_id: &str,
    result: TaskResult,
) -> Result<TaskResult> {
    // Cancellation holds this lock while stopping the controller. This keeps
    // an aborted prompt from publishing a failed result before cancellation
    // can publish the terminal cancelled result.
    let _task_lock = store.lock_task(task_id)?;
    let record = store.read_record(task_id)?;
    if let Some(existing) = store.read_result(&record)? {
        return Ok(existing);
    }
    store.write_result(&result)?;
    Ok(result)
}

fn clear_cancelled_current(
    store: &TaskStore,
    record: &TaskRecord,
    result: &TaskResult,
) -> Result<bool> {
    if result.outcome != "cancelled" {
        return Ok(false);
    }
    let _coordinator_lock = store.lock_coordinator(&record.coordinator_session_id)?;
    store.clear_current_if(&record.coordinator_session_id, &record.id)
}

async fn controller_inner(
    config: &Config,
    store: &TaskStore,
    task_id: &str,
) -> Result<TurnComplete> {
    let mut record = store.read_record(task_id)?;
    let task_dir = store.task_dir(task_id)?;
    let workspace = store.workspace_dir(task_id)?;
    let home = workspace.clone();
    let tmp = workspace.join("tmp");
    let path = task_path(&home, &worker_base_path()?);
    let mut rpc_env = HashMap::new();
    rpc_env.insert("HOME".to_owned(), home.display().to_string());
    rpc_env.insert("TMPDIR".to_owned(), tmp.display().to_string());
    rpc_env.insert("PATH".to_owned(), path);
    rpc_env.insert(
        "GH_CONFIG_DIR".to_owned(),
        config.github_config_dir.display().to_string(),
    );
    rpc_env.insert(BOBR_TASK_ID.to_owned(), task_id.to_owned());
    rpc_env.insert(
        "BOBR_TASK_ROOT".to_owned(),
        config.task_root.display().to_string(),
    );

    let mut rpc = RpcClient::connect(&config.rpc_socket, rpc_env).await?;
    let worker_session_id = record
        .worker_session_id
        .clone()
        .unwrap_or_else(|| format!("bobr-task-{}", runtime_name(task_id)));
    // session/state may report an idle chat from disk. Only session/new
    // restores that chat into a restarted daemon before session/prompt.
    let message_count = rpc
        .session_new(&config.worker_alias, &worker_session_id, &workspace)
        .await?;
    let prompt = if record.worker_session_id.is_some() {
        if message_count == 0 {
            bail!("worker session '{worker_session_id}' has no history; refusing follow-up");
        }
        build_followup_prompt(&record.request)
    } else {
        let _task_lock = store.lock_task(task_id)?;
        record = store.read_record(task_id)?;
        record.worker_session_id = Some(worker_session_id.clone());
        store.write_record(&record)?;
        build_worker_prompt(&record.request)
    };

    let log_path = task_dir.join("controller.log");
    rpc.session_prompt(&worker_session_id, &prompt, |frame| {
        task::append_json_line(&log_path, frame)
    })
    .await
}

fn task_path(home: &Path, base_path: &str) -> String {
    format!(
        "{}/.local/bin:{}/.cargo/bin:{base_path}",
        home.display(),
        home.display()
    )
}

fn coordinator_session_id() -> Result<String> {
    let session_id = env::var(ZEROCLAW_SESSION_ID)
        .context("ZEROCLAW_SESSION_ID is not set; run bobr-task from a ZeroClaw session")?;
    validate_session_id(&session_id)?;
    Ok(session_id)
}

fn resolve_owned_task(
    store: &TaskStore,
    coordinator_session_id: &str,
    task_ref: &str,
) -> Result<TaskRecord> {
    let task_id = if task_ref == "current" {
        store
            .read_current(coordinator_session_id)?
            .ok_or_else(|| anyhow!("no current task is selected"))?
    } else {
        task_ref.to_owned()
    };
    let record = store.read_record(&task_id)?;
    if record.coordinator_session_id != coordinator_session_id {
        bail!("task '{task_id}' belongs to another coordinator session");
    }
    Ok(record)
}

async fn summarize_task(
    store: &TaskStore,
    systemd: &Systemd,
    record: TaskRecord,
    current_task_id: Option<&str>,
) -> Result<TaskSummary> {
    let state = match store.read_result(&record)? {
        Some(result) => result.outcome,
        None => systemd.unit_state(&record.controller_unit).await?,
    };
    Ok(TaskSummary {
        label: task_label(&record.id)?.to_owned(),
        current: current_task_id == Some(record.id.as_str()),
        task_id: record.id,
        state,
        turn: record.current_turn,
        last_used_unix_ms: record.last_used_unix_ms,
    })
}

fn take_request(coordinator_workspace: &Path, request_file: &Path) -> Result<String> {
    if request_file.is_absolute()
        || request_file.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        bail!("request file must be a relative path below the coordinator workspace");
    }

    let workspace = fs::canonicalize(coordinator_workspace).with_context(|| {
        format!(
            "resolve coordinator workspace '{}'",
            coordinator_workspace.display()
        )
    })?;
    let unresolved = workspace.join(request_file);
    let metadata = fs::symlink_metadata(&unresolved)
        .with_context(|| format!("inspect request file '{}'", unresolved.display()))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        bail!(
            "request file '{}' is not a regular file",
            unresolved.display()
        );
    }
    let resolved = fs::canonicalize(&unresolved)
        .with_context(|| format!("resolve request file '{}'", unresolved.display()))?;
    if !resolved.starts_with(&workspace) {
        bail!(
            "request file '{}' escapes the coordinator workspace",
            unresolved.display()
        );
    }

    let request = fs::read_to_string(&resolved)
        .with_context(|| format!("read request file '{}'", resolved.display()))?;
    let request = request.trim();
    if request.is_empty() {
        bail!("request file '{}' is empty", resolved.display());
    }

    // Only the coordinator's top-level request-*.md files are disposable.
    // Consume them before task validation or launch can fail.
    if unresolved.parent() == Some(workspace.as_path())
        && let Some(name) = unresolved.file_name().and_then(|name| name.to_str())
        && name.starts_with("request-")
        && name.ends_with(".md")
        && let Err(error) = fs::remove_file(&unresolved)
    {
        eprintln!("warning: could not remove request file '{name}': {error}");
    }
    Ok(request.to_owned())
}

fn build_worker_prompt(request: &str) -> String {
    format!(
        "You are bobr_worker. Your current directory, HOME, and PATH are dedicated to this task.\n\
         Work only on the task below. Do not inspect or modify parent or sibling task directories.\n\
         Run long-lived builds and tests through `bobr-task run -- <command>`.\n\
         Work non-interactively: make reasonable assumptions, and report a blocker in the final result if the task cannot be completed.\n\n\
         TASK:\n{request}\n"
    )
}

fn build_followup_prompt(request: &str) -> String {
    format!("FOLLOW-UP:\n{request}\n")
}

fn task_workspace(store: &TaskStore, task_id: &str) -> Result<PathBuf> {
    fs::canonicalize(store.workspace_dir(task_id)?)
        .with_context(|| format!("resolve workspace for task '{task_id}'"))
}

fn task_working_directory(workspace: &Path) -> Result<PathBuf> {
    let working_directory =
        fs::canonicalize(env::current_dir()?).context("resolve current working directory")?;
    if !working_directory.starts_with(workspace) {
        bail!(
            "current directory '{}' is outside task workspace '{}'",
            working_directory.display(),
            workspace.display()
        );
    }
    Ok(working_directory)
}

fn print_json(value: &impl Serialize) -> Result<()> {
    println!("{}", serde_json::to_string(value)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_consumes_top_level_temporary_requests() {
        let workspace = tempfile::tempdir().unwrap();
        fs::create_dir(workspace.path().join("requests")).unwrap();
        for name in [
            "requests/request-update.md",
            "AGENTS.md",
            "request.md",
            "request-test.txt",
        ] {
            let path = workspace.path().join(name);
            fs::write(&path, "  Update gzip and run its tests.\n").unwrap();
            assert_eq!(
                take_request(workspace.path(), Path::new(name)).unwrap(),
                "Update gzip and run its tests."
            );
            assert!(path.is_file());
        }
    }

    #[test]
    fn invalid_requests_are_not_consumed() {
        let workspace = tempfile::tempdir().unwrap();
        let name = Path::new("request-invalid.md");
        let path = workspace.path().join(name);
        for bytes in [b" \n".as_slice(), b"\xff"] {
            fs::write(&path, bytes).unwrap();
            assert!(take_request(workspace.path(), name).is_err());
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
    }

    #[test]
    fn rejects_request_paths_outside_the_coordinator_workspace() {
        let workspace = tempfile::tempdir().unwrap();
        let outside = tempfile::NamedTempFile::new().unwrap();

        assert!(take_request(workspace.path(), outside.path()).is_err());
        assert!(take_request(workspace.path(), Path::new("../request.md")).is_err());
    }

    #[test]
    fn rejects_a_symlink_request_file() {
        use std::os::unix::fs::symlink;

        let workspace = tempfile::tempdir().unwrap();
        fs::write(workspace.path().join("real.md"), "task").unwrap();
        let name = Path::new("request-link.md");
        symlink("real.md", workspace.path().join(name)).unwrap();

        assert!(take_request(workspace.path(), name).is_err());
        assert!(workspace.path().join(name).is_symlink());
        assert!(workspace.path().join("real.md").is_file());
    }

    #[test]
    fn worker_prompt_contains_only_the_explicit_request_and_preamble() {
        let prompt = build_worker_prompt("Investigate the Bobr scheduler.");
        assert!(prompt.contains("TASK:\nInvestigate the Bobr scheduler."));
        assert!(prompt.contains("bobr-task run -- <command>"));
        assert!(!prompt.contains("coordinator conversation"));
        assert!(!prompt.contains("USER:"));
    }

    #[test]
    fn task_path_uses_only_task_local_bins_and_the_explicit_base() {
        assert_eq!(
            task_path(
                Path::new("/tasks/example/workspace"),
                "/run/wrappers/bin:/nix/store/agent/bin"
            ),
            "/tasks/example/workspace/.local/bin:\
/tasks/example/workspace/.cargo/bin:\
/run/wrappers/bin:/nix/store/agent/bin"
        );
    }
}
