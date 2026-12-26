# bobr-task

> DEPRECATED

`bobr-task` launches Bobr maintenance tasks from a ZeroClaw coordinator. Each
task receives its own `workspace/` directory, environment, and `bobr_worker`
session; that directory is both the worker's current directory and its home.
Controller metadata stays outside the workspace and the controller runs as a
transient user systemd unit. Task directories separate mutable state, not
mutually untrusted workers.

The initial interface is:

```text
bobr-task start <label> <request-file>
bobr-task list
bobr-task current
bobr-task select <task-id>
bobr-task continue <task-id|current> <request-file>
bobr-task status <task-id|current>
bobr-task result <task-id|current>
bobr-task history <task-id|current>
bobr-task cancel <task-id|current>
bobr-task cleanup <task-id|current|all>
bobr-task run -- <command> [args...]
```

The coordinator supplies a concise lowercase label with words separated by
hyphens, such as `check-bobr-release-gate`, and a relative path to a UTF-8
request file in its workspace. `start` combines the label with local time to
create a naturally sortable task ID such as
`261110184237.check-bobr-release-gate`; a same-second collision gets a numeric
suffix. It reads the current coordinator session ID from
`ZEROCLAW_SESSION_ID`, copies the explicit request into task metadata, and
never reconstructs a request from conversation history. User text is read from
the file rather than interpolated into a shell command. ZeroClaw loads identity
and instruction files from the configured `bobr_worker` workspace; the task
workspace controls the worker's current directory and tool state.

For each `start` or `continue`, write a fresh `request-*.md` file in the
coordinator workspace root. The launcher removes it as soon as it reads a
valid request, even if the command later fails. A removal failure only
produces a warning. Invalid requests, other filenames and files in
subdirectories are left alone.

`continue` reopens the same worker session in the same workspace before
sending the follow-up. After a daemon restart, ZeroClaw restores the saved
chat history. If the session is missing, its history is empty or its identity
or workspace does not match, the follow-up is not sent.

Completed turns are kept as immutable `result.NNNN.json` files;
`result` returns the current terminal result, while `history` returns all
completed turns in order. Task operations are limited to tasks owned by the
current coordinator dialog.

`start`, an accepted `continue`, and `select` make a task current for that
dialog. `list` shows its tasks by most recent explicit use, and `current`
reports the selection. Commands that take a task accept the literal `current`
instead of an ID. Cancelling the selected task clears the selection without
falling back to an older task; cancelled tasks remain available by exact ID but
cannot be selected again.

`cleanup` deletes the corresponding ZeroClaw worker session and atomically
renames the terminal task directory to the sibling `.trash-<task-id>`; it
never deletes task contents. Keeping source and destination under the same
parent also makes the rename compatible with ZeroClaw's Landlock sandbox. The
command refuses an active task. `cleanup all` processes all terminal tasks
owned by the current coordinator dialog, skips active tasks, ignores existing
trash entries, and reports incompatible, invalid, or failed tasks without
stopping at the first failure. Cleaning the selected task clears `current`
without selecting a replacement.

The host must provide an explicit `BOBR_TASK_BASE_PATH` containing absolute
directories. A worker receives only its task-local `~/.local/bin` and
`~/.cargo/bin` followed by that base path; it does not inherit the daemon's
ambient `PATH`. `HOME` is the task's `workspace/` directory and `TMPDIR` is its
`workspace/tmp/` subdirectory. The base path must provide `systemd-run` and
`systemctl`.

Worker sessions use `GH_CONFIG_DIR` when set; otherwise they share the GitHub
CLI configuration in `/mnt/zeroclaw/.zeroclaw/github`.

Workers run long-lived builds and tests through `bobr-task run`. It starts one
transient command unit for the current task and relays its output and exit
status. `cancel` sends `SIGINT` to that unit first, waits for cooperative
shutdown, and only then aborts the ZeroClaw session. Systemd uses `SIGKILL`
after 30 seconds if the command does not stop.

This project currently targets the ZeroClaw 0.9.1 local JSON-RPC interface.

## Development

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

NixOS builds the same source with [`package.nix`](./package.nix); CI does not
publish a separate binary artifact.

Licensed under either the MIT license or Apache License 2.0.

