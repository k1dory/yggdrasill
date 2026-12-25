# Talking to the agent and reaching its workspace

Until now a sandbox was a batch machine: you queued a task, the harness ran it to the end,
and you read the result. This document describes the conversation model that replaces it,
how it is built, and the workspace file access that comes with it (tree, read, upload).

## What you can do

```sh
sandboxctl chat sb_1234                       # replay the conversation, then talk
> add integration tests for the checkout flow
17:02:11   ⚙ Read
17:02:14 agent: I read the checkout module; adding tests under tests/checkout/.
> /attach ./spec/checkout.md                  # uploaded to /workspace/uploads/checkout.md and announced
> use the acceptance criteria from the attached spec
17:03:40 agent: Updated the tests to follow the spec's five criteria.
> /files repo/tests                           # the workspace, one level
> /close                                      # ends the open conversation; the run finishes
> /quit

sandboxctl messages sb_1234                   # the conversation so far
sandboxctl files sb_1234 repo -depth 2        # tree
sandboxctl cat sb_1234 repo/tests/checkout_test.py
sandboxctl put sb_1234 ./fixtures.json uploads/fixtures.json
```

Over the API the same is `POST /v1/sandboxes/{id}/messages` (JSON `{text, attachments}` or
multipart with `text` and `file` parts), `GET /v1/sandboxes/{id}/messages` (one page, `?after=`),
`GET /v1/sandboxes/{id}/messages/stream` (SSE: replay, then live), `POST .../messages/close`,
`GET /v1/sandboxes/{id}/files?path=&depth=`, `GET`/`PUT /v1/sandboxes/{id}/files/content?path=`.

## The conversation model

A sandbox's conversation is a chain of runs that share one harness session. The main path, and the
deployment's default harness (`claude-agent-acp`), is an ACP harness (`input: acp`,
[below](#acp-harnesses)): one protocol for every agent, through which
the runner sets the mode, the model and the system prompt, records diffs and permission
decisions, counts usage per turn and continues the session in the next run. `text` and
`stream-json` remain for harnesses that do not speak ACP. Three things make the conversation
continuous:

Choosing the run that carries a message and recording it happen under one lock per sandbox
shared by every replica (an advisory lock in PostgreSQL), so two messages sent at the same
moment join the same conversation instead of starting two.

The rest of this section is the fallback for harnesses without ACP (`claude -p`, `codex exec`, a
script). Claude is not one of them: run it as `claude-agent-acp` with `input: acp`. `claude -p` in
a pod refuses every edit and non-read-only command since Claude Code 2.1.302 (nobody is there to
approve them), and permission flags are no substitute for requests the profile's `permissions`
answers and the run records.

1. **A message reaches a run in progress as input — in stream-json mode.** `POST /messages` on a
   sandbox whose run is running (or queued) appends an `input` event; the runner hands it to the
   harness's stdin. That needs a harness started in streaming-input mode:

   ```yaml
   harness:
     command: 'claude -p --input-format stream-json --output-format stream-json --verbose --permission-mode bypassPermissions --permission-prompts none'
     input: stream-json      # one JSON user message per line; the conversation stays open
     chat_idle: 600          # seconds without a new message after a turn before it is closed
   ```

   In `stream-json` mode the runner sends the task as the first user message and every later
   message as another one, so the harness keeps its context and answers each in the same
   process. The delivery is reported as `input`.

   A `text`-mode harness (the default input of a profile that names its own command) gets its task on stdin and then EOF: `claude -p` reads a
   non-terminal stdin to its end before it starts. Its messages never become `input` events. A
   message for a run that is still queued joins that run's task (reported as `input`; the task
   is what the harness reads; one that resumes after a rollout reads no task, so the message
   follows it as the next run, `resumed`), and one sent while the run is executing is queued as the next run
   (`resumed`, `resume_of` the running run): it starts when that run finishes and continues the
   session it reported. `POST /runs/{run}/input` on a text-mode sandbox is refused with 409.

2. **Between runs the session is resumed.** When no run is active, `POST /messages` queues a new
   run with `mode: message`, `resume_of` the latest run of the session and the message as the
   task. The runner executes the profile's `resume_command` with `$SANDBOX_SESSION` (the id the
   control plane captured from the harness output: Claude Code's `session_id`, Codex's
   `thread_id`) and the message in `$SANDBOX_RESUME_PROMPT`:

   ```yaml
   harness:
     resume_command: 'claude -p "$SANDBOX_RESUME_PROMPT" --resume "$SANDBOX_SESSION" --output-format stream-json --verbose --permission-mode bypassPermissions --permission-prompts none'
   ```

   The delivery is reported as `resumed`. With no session to continue (a sandbox that never
   ran, or whose harness never reported a session) the message starts a fresh conversation
   (`new`). This path works with any harness, including plain `claude -p` and `codex exec`.

3. **An open conversation ends cleanly.** `POST /messages/close` (or `/runs/{run}/close`) sends a
   `run.close` control event; the runner closes the harness's stdin, the harness exits, the run
   finishes with its exit code and usage. In `stream-json` mode the runner also closes the
   conversation by itself after `chat_idle` seconds without a message following a completed turn
   (default 10 minutes), so an idle chat does not hold a pod and a run open forever. The next
   message resumes the session (point 2). A queued run (`POST /runs`) does not wait for that period:
   the open conversation closes as soon as its turn ends. A message that arrives while the
   conversation closes is not lost: the runner reports the last input its harness took, and what
   came after it is queued as the next run in the write that finishes this one. Cancelling a run (`/cancel`) stops the harness and
   everything it started (its process group): SIGINT first (`claude -p` completes its turn and
   writes its result on it), SIGTERM 5 seconds later if it is still running. Whatever the harness
   leaves running in its group when it exits gets SIGTERM, then SIGKILL 10 seconds later.

   The deployment's default harness is not `claude -p` but Claude over ACP (`claude-agent-acp`,
   `agent.harnessInput: acp` in the chart, `kube.harness_input` in sandboxd's configuration), and
   every shipped Claude profile is ACP. A deployment that still runs `claude -p` as a fallback
   needs `--permission-mode bypassPermissions --permission-prompts none`: since Claude Code 2.1.302 `-p` starts in a manual mode that refuses every
   edit and non-read-only command nobody approves, and in a pod nobody does. The sandbox is the
   boundary; for recorded per-request decisions use ACP. Its MCP configuration names the servers
   by their gateway bridge URLs. A fallback `codex exec --json` gets its usage counted from each
   `turn.completed`; in a pod it needs full access (`sandbox_mode = "danger-full-access"`,
   `approval_policy = "never"`) and `--skip-git-repo-check`. Every shipped profile, Codex's
   included, runs over ACP.

Forced rollouts keep working on the same mechanism: the interrupted run is re-queued with
`mode: resume` and the harness is told to continue where it left off.

### Several chats in one sandbox

A sandbox has one conversation, `main`, and any number of others beside it: `POST /v1/sandboxes/{id}/chats`
opens one, `chat` in `POST /messages` and `/runs` addresses it, `?chat=` on `GET /messages`,
`/messages/stream` and `/runs` reads it. Without `chat` a message goes to `main` and a read shows
every chat, each turn with its `chat_id` (absent for `main`).

- **Context.** Each chat has its own agent session; the agent is told nothing of the other chats.
  Messages carried over from an ended run, drafts and cancelled runs stay in their chat. The
  workspace is one: files, and whatever the agent keeps in its home directory, are shared.
- **Order.** The sandbox runs one run at a time, in the order they were queued. While another chat
  has a run waiting, the chat in progress takes no more messages: they become its next run, behind
  the waiting one (`delivery: resumed`), its run ends after its turn, and `POST /runs/{run}/input` is
  refused with 409. So a chat waits at most for what the others had said before it, never for a chat
  that goes on talking. A turn is not interrupted: a long one, or one that waits for a person
  (`ask_timeout`), holds the queue until it ends.
- **Upgrade.** Open chats once every replica of the control plane runs this release: an older one
  refuses `chat` and takes every run for one conversation. Runners of older releases work as they are.

`GET /v1/chats?owner=&limit=&cursor=` lists the chats of every sandbox of the tenant (of the owner), the
latest activity first, in pages (`next_cursor`). Each entry has its `state`: `working`,
`waiting_person` (the agent asked something: `pending_request`), `queued`, `error` or `idle`, with
`last_run`, `last_activity` and the number of `waiting` messages. The list is read from the database: it
wakes nothing, and a chat whose sandbox lost its pod is `error`, not `working`. `last_activity` moves
when a message comes and when a run starts or ends, not with every line of output.

### Deleting a conversation

| Call | Effect |
|---|---|
| `DELETE /v1/sandboxes/{id}/chats/{chat}` | the chat and what was said in it; `main` is refused (400) |
| `DELETE /v1/sandboxes/{id}/chats/{chat}/messages` | what was said; the chat stays (the form for `main`) and its next message starts a new agent session |
| `DELETE /v1/sandboxes/{id}?conversation=delete` | the sandbox and every conversation of it, also when the sandbox is gone already (its tenant or an administrator; 404 for anyone else) |
| `DELETE /v1/sandboxes/{id}?conversation=keep` | the sandbox; its runs and events stay, texts included |
| `DELETE /v1/sandboxes/{id}` | the sandbox; its conversations as `sandbox.deleted_conversations` says |

`sandbox.deleted_conversations` (`deletedConversations` in the chart) is `keep` by default. With `delete`
a sandbox that is deleted or expires (`ttl`) takes its conversations with it, and `conversation=keep` is
an administrator's: 403 `conversation_not_kept` for anyone else. **It holds for deletions that begin
from then on.** What sandboxes deleted before have left stays until it is deleted by id with
`conversation=delete`; turning the setting on erases nothing by itself.

`sandbox.event_retention` does not replace it: 0s keeps events for ever, and a time limit deletes the
old events of deleted sandboxes, but not the tasks of their runs.

204: all of it is erased. 202: it is no longer shown under the chat, and the server is still erasing
its events, in batches; it goes on after a restart. Repeating a call is safe. While a run of the chat is queued or running the answer is
409 and names the run: cancel it first. A message sent at the same moment is either before the
deletion (409 for the deletion) or refused (404), or, when the chat was only emptied, the first of
the new conversation.

**Erased:** tasks, the instructions and permissions of messages, messages (those the agent has not taken included), output, tool calls, requests and
replies, drafts, the session id (kept, for the sandbox's runner alone, until the session is erased
from the volume, see below), the chat's title, and the copies in the stored answers of requests
with an `Idempotency-Key` (a retry still gets its answer, without the text and the names of files).

**Kept:** the run without its text: usage, cost, model, times, status, `erased_at`. `GET /v1/usage`
answers as before: gateway decisions stay as rows without their data, and so do the sandbox's status
changes. A `chat.erased` event tells readers of the log to drop what they show.

**Erased from the sandbox's volume, by its runner:** the agent's sessions of the chat's runs, and the
attachments in `uploads/` its messages list, unless a message of another conversation of the sandbox
names the file (one the event retention removed no longer counts). The runner does it between runs and before it takes the next one. The answer to the
deletion does not wait for that. A sleeping sandbox is not woken: it is done at its next start, before
the first run. Under a runner of an older release it waits for a newer one. What cannot be erased is
tried again, at least hourly, and does not keep runs from starting; the pod's log says so. A run
waits for the erasure about a minute at most: with much to erase, or an agent's command that hangs, the
rest is done after it.

| Agent | What goes |
|---|---|
| Claude Code | `~/.claude/projects/<directory>/<session>.jsonl`, the `<session>` directory beside it (subagents, large tool results), and the session's entries in `file-history`, `session-env`, `tasks`, `todos`, `debug` |
| Codex | what `codex delete --force <session>` deletes: the rollout file, archived or not, and the thread in its database |
| OpenCode | what `opencode session delete --standalone <session>` deletes |
| Hermes | what `hermes sessions delete --yes <session>` deletes |

Only by the exact session id, only in the agent's home, and never through a symbolic link.

**Not erased by any of this:**

- The agent's memory (`~/.claude/projects/<directory>/memory`, `~/.codex/memories`,
  `~/.hermes/memories`, instruction files): it is shared by the sandbox's conversations, and may hold
  what the agent noted in the deleted one.
- Files the agent made or copied in the workspace, attachments from elsewhere than `uploads/`, and
  attachments of messages the event retention had already removed.
- What the agents' programs leave: their own logs (`~/.hermes/logs`, OpenCode's `log`), temporary files
  until the pod ends, and, in the databases of Codex, OpenCode and Hermes, the bytes of deleted rows
  until the space is used again. If the pod stops while Codex deletes a session, rows of the thread may
  stay in its database.
- Sessions of an agent other than these four, and of conversations deleted before this release.
- File listings and paths of the files API: only with the whole sandbox.
- Logs: the harness's own output is in the pod's log, and in whatever collects it, along with the
  gateway's and access logs and exported traces. Runners of older releases also log the first 80
  characters of a task.
- Copies of the database (backups, WAL) until they expire, and what clients already received.
- For at most a day, hashes of keyed requests and of output batches.
- Conversations of a sandbox deleted while they were kept, until they are deleted by its id.

**Upgrade.** Delete conversations once every replica of the control plane runs this release. The
database keeps an older one from storing text for a deleted conversation, but such a replica still
lists the chat (without its title), and a sandbox whose delete it finishes keeps its conversations.

### Instructions and permissions of one message

`instructions` and `permissions` in `POST /messages` and `POST /runs` hold for the run that carries the
message. A message whose settings differ from the open run's does not join it: it is queued as the next
run of the same session (`delivery: resumed`), after a turn at most, and later messages wait behind it.
The comparison is by content: equal settings do not start the agent again.

```json
{"text": "Review the report", "instructions": "Answer in one paragraph.",
 "permissions": {"mode": "ask", "ask_timeout": 120, "deny_tools": ["Bash"]}}
```

`instructions` (up to 32 KiB, 413 above) go to the agent's system prompt after the profile's. They are
in `GET /runs/{run}` until the conversation is deleted, and in no message list, event or log.
`permissions` only narrow the profile: `mode` goes from `allow` to `ask` to `deny`. What the sandbox's
harness cannot be held to is refused with 400 before the message is accepted. A runner of an older
release does not run such a message, and the conversation says so.

| Harness | `instructions` | `ask`, `deny` | Tool lists |
|---|---|---|---|
| Claude over ACP | yes | yes | yes |
| `claude -p` | yes | 400: it asks nothing | 400 |
| Codex over ACP | 400: it writes them into the session, where they stay | yes | 400 |
| OpenCode | 400: the same | 400: an earlier "always allow" stays in its database and goes before a later `deny` | 400 |
| Hermes | 400: not checked | 400: it asks only about commands it takes for dangerous | 400 |

What the two modes stop, tried on the real agents by the image check (`hack/ci/images.sh`):

| | Claude over ACP | Codex over ACP |
|---|---|---|
| Edit of a file | asked, refused | asked, refused |
| Command | asked, refused, one that only reads included | asked when it wants out of the sandbox; otherwise it runs in Codex's read-only sandbox, and where that does not start (a pod) it fails |
| Tool of an MCP server | asked, refused | asked, refused |
| Profile in a mode that does not ask | put in `default` for the run | put in `read-only` for the run |
| Rules that allow without asking | the settings files' are overruled | a `.rules` file of Codex, in its home, `/etc/codex` or the repository, makes the run fail, naming the file |
| Reading | files of the agent's directory are read unasked; elsewhere asked | unasked |
| No answer in `ask_timeout` | the action is refused, the turn goes on | Codex ends the turn on a refusal; the runner has it go on, at most 5 times in a row |

Not stopped by either: hooks and MCP servers that the repository or the home directory configures start
with the agent, and act as programs of their own; a process an earlier run left behind goes on.

`allow_tools` and `deny_tools` (Claude's names, up to 64 each) take tools away: one that is not in
`allow_tools`, or is in `deny_tools`, is not offered to the model. An MCP tool is
`mcp__server__tool`. `Edit(path)` and `Write(path)` allow or deny only files the pattern matches,
relative to the agent's directory (`**` any path, `*` and `?` within a name), by their real place: a
link does not lead out of an allowed directory, or around a denied one. A rule names one tool: to keep
`reports/` from changing, deny both `Edit(reports/**)` and `Write(reports/**)`, and `Bash`.

With `ask` or `deny`, the message's or the profile's, Claude reads the attachments of the conversation
without a question: those files alone, by their exact paths, and not through links.

Upgrade: use `instructions` and `permissions` only when every replica of the control plane is of a
release that has them. An older replica answers 500 to the runner that asks it for such a run; the
runner asks again every 5 seconds until a newer replica answers, and the sandbox's queue waits
meanwhile. Before going back to an older release, cancel the queued runs that carry these settings:
under it they wait until they are cancelled.

### One message: its id, state and cancelling it

The answer to `POST /messages` has a `message_id`. The same id is on the message's turn in the history
and the stream, beside the numeric `id`, which stays the cursor. It does not change when another run
takes the message over, and a repeat under the same `Idempotency-Key` gets it again.

`client`, an object of strings (2 KiB of JSON), is the client's own label: it comes back with the turn
and the message, is not given to the agent, and is erased with the conversation.

`GET /messages/{message_id}` says what became of it: `waiting`, `taken`, `cancelled` or `failed` (its run
ended, and whether the agent got it is not known: do not send it again without asking the person). `DELETE` cancels one that waits:

| Where the message is | `DELETE` |
|---|---|
| in a run that has not started, or not handed to the runner | 200 at once |
| in an ACP runner, behind the agent's turn | the runner is asked: 200, or 409 `message_taken` |
| the runner does not answer within 10 s | 504: read the message, it may be cancelled |
| in a runner of an older release | 409 `runner_outdated` |
| with the agent, or on the stdin of a `stream-json` one | 409 `message_taken` |
| its run ended before the agent confirmed it | 409 `message_failed` |
| in the task of a waiting run where it cannot be told from the rest (a replica of an older release added to it) | 409 `conflict`: the run can be cancelled |

A runner of a release that does not say what the agent got passes messages on at once: one handed to it is
`taken` and does not count as waiting. If its run is then stopped, the message may still become `failed`.

A cancelled message stays in the history with `state: cancelled`, and a system turn (`acp.undelivered`,
`unprocessed`) names it to clients that have shown it. When its run ends while the runner is being asked,
the message is cancelled or refused then; it does not go to the next run.

Messages keep their order. At most 50 of a chat wait (429 `queue_full`). With a text-mode harness several
messages may share one run and one turn, which then carries the id of the first.

### Another model for an existing sandbox

Add it to `model.allowed` of the sandbox's profile: existing sandboxes offer it at once (see
"Changing the list" below). The model used when none is asked for stays the one of creation.

### ACP harnesses

`input: acp` makes the profile's command an [Agent Client Protocol](https://agentclientprotocol.com)
agent and agent-runner its client, over the agent's stdio (JSON-RPC). The image carries the
adapters for both vendors and OpenCode, pinned in `hack/ci/versions.env`:

```yaml
harness:
  command: claude-agent-acp        # or codex-acp, opencode acp, any agent that speaks ACP (gemini --experimental-acp…)
  input: acp
  permissions: allow               # allow (default) | deny | ask (a person answers)
  # ask_timeout: 900               # with permissions ask: seconds a request waits for a person
  mode: default                    # optional: the session mode (claude-agent-acp default, codex-acp agent-full-access, OpenCode build)
  mcp: auto                        # auto (default) | always
  thought_level: high              # optional: the reasoning level (config option of category thought_level)
  instructions: file               # optional: file | env:NAME (default: system prompt, else a prefix)
  session_meta:                    # optional: _meta of every session request (agent-specific options)
    claudeCode: {options: {maxTurns: 200, promptSuggestions: false}}
  tool_io: input                   # optional: off (default) | input | full: keep tool calls' arguments, results
  auth_method: api-key             # optional: the agent's authentication method (ACP authenticate)
```

The ACP side of agent-runner is [`github.com/k1dory/acpx`](https://github.com/k1dory/acpx), the platform's client layer over acp-go-sdk
v0.13.5: what the SDK does not type (the client system prompt, steering, notices, compaction
updates, the client's session capabilities) is carried there at the JSON-RPC level, with ready
calls (`acpx.Dial`, `Conn.Steer`, `acpx.Configure`, `acpx.SessionMeta`).

- **One session per conversation.** The run's task is the first `session/prompt` of a new
  session; every later message is the next prompt of the same session (a message sent while a
  turn runs waits for it to end). A run that continues the conversation (the next message after
  the run finished, a rollout) continues the session it reported: with `session/resume` when the
  agent declares it (`sessionCapabilities.resume`; nothing is replayed), else with
  `session/load` (the history the agent replays is not written again), else in a new session,
  which the runner reports. `resume_command` is not used.
- **Mode.** `mode` (`HARNESS_MODE`) is set right after the session opens, new or continued: through
  the agent's configuration option of category `mode` when it has one, else `session/set_mode`.
  The ids are the agent's own: claude-agent-acp `default` (its permission checks on, so requests
  reach the runner), codex-acp `agent-full-access` (its default `agent` mode needs Codex's
  bubblewrap sandbox, which does not start in a pod, and lets a reviewer model decide), OpenCode
  `build`. A mode the agent does not offer is reported with the ones it does; the agent keeps
  its own.
- **Model.** The profile's `model.name` (`SANDBOX_MODEL`) is selected through the agent's
  configuration option of category `model`: the same value, a provider-qualified one
  (OpenCode's `anthropic/claude-…`) or an option of that name. An agent without such an option,
  or without that model, is told nothing and the run says so; its own configuration decides
  (`ANTHROPIC_MODEL`, Codex's `model`).
- **Model per message.** `model.allowed` in the profile lists what a message or a run may ask for with
  `model`, besides `model.name`; `GET /v1/sandboxes/{id}/models` shows it. Without `model` a message
  is for the profile's own one, whatever the message before asked for. The runner changes the model
  between two turns (`session/set_config_option`); a message for another model never joins the turn in
  progress. The conversation gets an `acp.model` system turn: `selected`, or `refused` when the agent
  does not offer the model or declines; what asked for it is then not processed, never answered by
  another model. Other harnesses have one model per run: a message for another one is the next run
  (`requested_model`), started with it in `SANDBOX_MODEL` and `ANTHROPIC_MODEL`. The runner cannot
  check that such a command uses them, so `allowed` is for commands that do. The list is not
  enforced at the gateway: an agent may still call another model its policy lets it reach. A run's
  `usage_by_model` splits its usage when there was more than one.
- **Changing the list.** A new revision of the profile that changes `model.allowed` holds at once for
  its existing sandboxes, without a restart, also when their agent names a pinned revision. This is
  how a sandbox gets a new model. A model taken off the list is refused from the next message on (400
  with the models that are left, also for `POST /runs/{run}/input` to a run on it); a run queued for
  it is not started and the conversation gets the `refused` turn; a turn in progress goes on, and so
  does what its open conversation accepted before. Only `model.allowed` travels. A revision that
  also changes `harness`, `model.name`, `model.env` or `env` adds no model to existing sandboxes, as it
  may not work with the harness they run, but still takes models off: they keep, of the list they were
  created with, what the revision still has as `name` or in `allowed`. The sandbox's own model stays in
  any case; to close that one, change the policy. When the profile is deleted the list of creation holds.
- **Authentication.** An agent that refuses `session/new` with "Authentication required" names
  its methods in `initialize` (`authMethods`); `auth_method` makes the runner `authenticate`
  with one of them before the session (codex-acp: `api-key`, with the key in the environment).
  Without it the runner reports the methods the agent offers. An adapter may also take the
  choice from its own environment (codex-acp: `DEFAULT_AUTH_REQUEST`).
- **MCP servers** of the agent's connections go into `session/new` (and load, resume) as HTTP
  servers, by their gateway bridge URLs. With `mcp: auto` the agent must announce
  `mcpCapabilities.http`, otherwise they are left out with a notice; `mcp: always` passes them
  anyway, for an agent that takes them without saying so (Hermes).
- **Instructions.** An agent that declares the client system prompt
  (`sessionCapabilities.systemPrompt`: claude-agent-acp; codex-acp, which hands it to Codex as
  `developer_instructions` after the config's own) gets the agent definition's
  instructions as one, appended to its own, in `session/new` and again in a load or resume (a
  system prompt is not part of the history): they survive the agent compacting its context. Any
  other agent gets them ahead of the task in a new session's first prompt, in an
  `<instructions>` block, unless the profile says where its configuration reads them
  (`instructions`): `file` writes them to `~/.sandbox/instructions.md`
  (`$SANDBOX_INSTRUCTIONS_FILE`) before the agent starts, which OpenCode's `instructions` names;
  `env:NAME` exports them as `NAME` (Hermes's `HERMES_ENVIRONMENT_HINT`). Either way they are part
  of the agent's system prompt and the first prompt carries no copy. (acp-go-sdk v0.13.5 has no
  systemPrompt field: [`github.com/k1dory/acpx`](https://github.com/k1dory/acpx) adds it at the JSON-RPC level.)
- **Reasoning level.** `thought_level` (`HARNESS_THOUGHT_LEVEL`) is selected like the model,
  through the agent's configuration option of category `thought_level` (codex-acp
  `reasoning_effort`, OpenCode `effort`, Hermes `reasoning_effort`), by value or display name.
- **Tool calls.** The conversation names the tools the agent used. `tool_io` keeps more: `input` the
  arguments and the files a call touches, `full` its result as well. A reader gets them with
  `?tools=full` on `/messages` and `/messages/stream`: a `tool` turn then has the call in `data`,
  and its updates come as `tool_update` turns with the same `tool_call_id`. An agent may start a call
  before its arguments are there and name it by them afterwards (Claude's `Terminal` becomes the
  command): with `tool_io` that comes at once, as an update with a `title` and no `status`; without it
  the first title stays, since the new one is the arguments. Each field is at most
  16 KiB of JSON; a longer one is a string with its beginning and `input_truncated` or
  `output_truncated`, and the rest is not kept. Arguments and results may hold secrets: the runner
  replaces those it knows with `[masked]` (variables named like a token, key or password, passwords
  in URLs, the pod's own key and token; from 8 characters), not what a tool found elsewhere. With
  `stream-json` the harness writes its tool calls itself: they are in the raw output whatever the
  setting, which then decides the masking and what `tools=full` shows. Codex's own `--json`
  output is not read for this; its ACP adapter is.
- **Session options.** `session_meta` (`HARNESS_SESSION_META`, at most 16 KiB of JSON) is the
  `_meta` of every session request: claude-agent-acp takes `claudeCode.options` from it
  (`maxTurns`, `maxBudgetUsd` — the turn ends with `budget_exhausted` —, `promptSuggestions`,
  `fallbackModel`, `effort`). It is configuration: no secret goes there.
- **Deadlines.** Each call that opens the session (`initialize`, `authenticate`,
  `session/resume`, `session/load`, `session/new`, and each of the settings after them) has
  `HARNESS_ACP_SETUP_TIMEOUT` seconds of its own to answer (default 300; `authenticate` gets
  `ask_timeout` when that is longer and `permissions` is `ask`). What runs out of time is what
  fails otherwise: a resume or a load that does not answer falls back (to a load, then to a new
  session), a setting that does not answer is reported and the agent keeps its own, and
  `initialize`, `authenticate` or `session/new` end the run (exit 1) with a notice. One prompt
  may run for `HARNESS_TURN_TIMEOUT` seconds (default 7200); past it the runner cancels the
  turn (`session/cancel`) and ends the run with exit 1 and a notice: the run is `failed`, not
  `cancelled` (that is a person's `/cancel`). A call still stuck 5 seconds after its deadline
  (an agent that stopped reading its input) has the agent's process group killed under it. Both
  are set in the profile's `env`.
- **Permissions.** `session/request_permission` is answered by `permissions`: the agent's
  `allow_once` (else `allow_always`) option, or with `deny` its `reject_once` (else
  `reject_always`). The sandbox, its policy and the gateway stay the boundary either way. Every
  request and its decision is a line of the run's output, with the change's diff when the
  request carries one (OpenCode and Hermes send it nowhere else).
- **A person in the loop (`permissions: ask`).** The cloud works like an agent at a terminal: what
  the agent asks a person reaches the person, and the turn waits for the answer.
  - A permission request becomes an `acp.request` line with the agent's options and the
    change's diff; the agent may also ask questions (ACP elicitation, which the runner then
    offers): a form (Claude's AskUserQuestion, an MCP server's form) with its JSON Schema, or a
    link to open (an MCP server's OAuth sign-in).
  - In the conversation it is a `request` turn whose `data` is that line. The answer is
    `POST /v1/sandboxes/{id}/requests/{request_id}` with the request turn's `run_id` (an answer
    goes to the run that asked, never to a later one): `{"run_id": …, "option_id": …}` for a
    permission, `{"run_id": …, "action": "accept", "content": {…}}` for a form (each answer of
    its field's type and among its choices), `{"action": "accept"}` to consent to a link,
    `{"action": "decline"}` / `"cancel"`. A link question is also answered when the agent reports
    the interaction complete. It travels to the run as a `reply` input event; the
    runner checks it against the request (an option offered, the form's required and known
    fields) and answers the agent.
  - The resolution is an `acp.request_resolved` line (a `resolved` turn): `outcome` (the
    option's kind, `accept`, `decline`, `cancelled`, `not_waiting` for an answer to a request no
    longer waiting) and `by` (`user`, `timeout`, `invalid`, `cancelled`). Unanswered within
    `ask_timeout` (default 15 minutes), a permission is refused and a question cancelled.
  - While the turn waits, the run is in progress: the sandbox does not go to sleep, and the
    conversation's idle clock does not run.
  - All of it is ACP: `session/request_permission` and `elicitation/create` are the agent's own
    requests, relayed (`github.com/k1dory/acpx`: `Request`, `Pending`, `PermissionResponse`,
    `ElicitationResponse`). Claude (claude-agent-acp: forms and links), Codex (codex-acp),
    Hermes (forms) and OpenCode 2.x ask questions; every ACP agent asks permissions. Limit: with
    OpenCode the agent can answer its own permission requests through OpenCode's API on loopback
    (see OpenCode below).
- **Messages.** A message sent while a turn runs joins that turn when the agent takes steering
  (`_session/steering`, declared in initialize `_meta.steering.supported`: claude-agent-acp,
  codex-acp), the run's output says so; otherwise it waits for the turn to end and is the next
  prompt. Files a message attached (`attachments`, or uploaded with it) are listed after its text
  for every harness; an ACP agent gets them as `resource_link` blocks of the prompt, so it sees
  files, not words. A message that starts with `/` reaches the agent as a command only when the agent
  advertised that command (`available_commands_update`: `/compact`, `/review`…); any other is
  sent with a zero-width space ahead of it, so the agent reads it as text (OpenCode ends the turn
  empty on an unknown command).
- **End of the conversation.** The runner closes the session on the agent's side
  (`session/close`, when declared) so the agent writes its state, then ends the agent: stdin
  closed, a grace period, SIGTERM to everything it started and SIGKILL ten seconds later to what is
  left. What an agent starts in the background (Hermes's gateway daemon, a server of its own) does
  not outlive the run, also in a session of its own (`setsid`); the run is finished once it is gone.
  What is to stay is declared as a service ([below](#services-a-server-behind-the-preview)).
- **Output.** The runner writes what the agent reports as one JSON line each:

  | `type`            | fields                                                    | transcript |
  |-------------------|-----------------------------------------------------------|------------|
  | `acp.session`     | `session_id`                                              | — (the run's session) |
  | `acp.message`     | `text` (the agent's chunks of one message, joined)        | `assistant` |
  | `acp.tool_call`   | `tool_call_id`, `title`, `kind`, `status`, `diffs[]` (`path`, `change`, `old_path`, `old_text`, `new_text`, `old_size`, `new_size`, `truncated`), `diffs_replace` | `tool` |
  | `acp.tool_update` | `tool_call_id`, `status`, `title` (when it changed), `diffs[]`, `diffs_replace` | `log` |
  | `acp.permission`  | `tool_call_id`, `title`, `decision`, `diffs[]`, `diffs_replace` | `log` |
  | `acp.turn_start`  | — (its `turn`): the agent was given a prompt               | `log` |
  | `acp.turn_end`    | `stop_reason`                                             | ends the turn (`chat_idle` counts from here) |
  | `acp.thought`     | `text` (the agent's reasoning before a message, its chunks joined) | `log` |
  | `acp.plan`        | `entries[]` (`content`, `status`, `priority`): the whole plan each time it changes | `log` |
  | `acp.notice`      | `severity`, `title`, `text`: a notice for the user (a limit near, an error it recovered from) | `log` |
  | `acp.compaction`  | `compaction_id`, `status` (`in_progress`, `completed`, `failed`, `cancelled`), `error`, `text` (its summary) | `log` |
  | `acp.session_info`| `title`: the session's title as the agent names it        | `log` |
  | `acp.request`     | `request` (`request_id`, `kind`: permission / form / url, `title`, `message`, `options[]` (`option_id`, `name`, `kind`), `schema`, `url`), `diffs[]` | `request` (with `data`) |
  | `acp.request_resolved` | `request_id`, `outcome`, `by`                        | `resolved` (with `data`) |
  | `acp.commands`    | `commands[]` (`name`, `description`, `hint`): the agent's slash commands, the whole list each time it changes | `commands` (with `data`) |

  Every line written during a turn, its `usage` line too, ends with `turn`: `n`, the number of the turn in
  the run, and what it answers: `task` (the run's own), `inputs` (the ids of the input events, one more
  when a message joins by steering) or `resumes` (the run a rollout interrupted). A line without it was
  written between two turns or by a runner of an older release.

  Notices and compaction updates come only to a client that advertises
  `clientCapabilities.session.notices` / `.compaction`, which the runner does (the SDK cannot
  express them; [`github.com/k1dory/acpx`](https://github.com/k1dory/acpx) adds and decodes them).

  **The diffs of a tool call are those of its last line that has any.** A line repeats no diff
  the call's previous line already carried; one with different diffs says `diffs_replace`
  (Claude sends a preview in the tool call and the real hunks in an update; a permission
  request's diff may be refined by the call's update). `change` is the kind of change when the
  agent says it (codex-acp: `add`, `update`, `delete`, `rename` with `old_path`). A diff whose
  texts exceed 128 KiB keeps its path and sizes and is marked `truncated` (the file is in the
  workspace). Changes an agent makes through its shell (`sed -i`, a generator) come with no diff
  from any agent. The agent's stderr is passed through as it is.
- **Usage.** Each turn ends with one `{"type":"usage",…}` line the run's accounting adds up,
  whatever the agent's own convention:

  | agent | reports | recorded |
  |---|---|---|
  | claude-agent-acp | the turn's tokens; `usage_update.cost`, the session's cost so far | the tokens; the cost by what it grew since the previous turn (work the agent did in the background between turns included) |
  | codex-acp | the turn's tokens, cached apart, reasoning inside the output | as reported |
  | OpenCode | the last model call of the turn only; `usage_update.cost` | the last call's tokens (a turn of several calls is undercounted: the agent reports no more); the cost's growth |
  | Hermes | the session's running total | the share since the previous turn, its last total kept on the workspace (`~/.sandbox-acp-usage/`) so the next run of the session continues from it |

  Reasoning tokens (`thoughtTokens`) are added to the output only when the agent counts them
  beside it (`totalTokens` includes them on top of input and output).
- **Lost turns (Hermes).** When Hermes's gateway restarts in the middle of a turn, the session
  refuses every prompt (`unknown_execution`) until the lost turn is discarded: the runner sends
  the `/discard <id>` the refusal names and the prompt once more.
- **Gateway bridge.** Every connection out of the pod ends at the gateway, which requires the
  pod's client certificate (mTLS). Claude Code, git and curl present it from what agent-init
  writes; most other harnesses cannot (OpenCode on Bun, Hermes on Python's httpx, Codex on Rust
  read no client certificate from the environment). agent-runner therefore serves a bridge on
  the pod's loopback, `http://127.0.0.1:4480/https/<host>/<path>` (`$SANDBOX_GATEWAY_BRIDGE`),
  that forwards to `https://<host>/<path>` through the gateway with the certificate: headers and
  bodies unchanged (the gateway still swaps placeholder credentials and applies the policy),
  answers streamed, WebSocket upgrades carried. A profile points its harness's provider at it
  (`ANTHROPIC_BASE_URL`, OpenCode's provider `baseURL`, Codex's `model_providers.<id>.base_url`;
  Codex ignores `OPENAI_BASE_URL`), and the MCP servers an ACP
  agent gets in `session/new` are already bridge URLs. It reaches nothing the pod could not:
  the certificate is the pod's own and the network lock still admits only the gateway.
- **Which run calls.** The MCP servers a run gets have addresses of its own,
  `http://127.0.0.1:4480/run/<run>/https/<host>/<path>`. When the run is this sandbox's and in
  progress, the gateway adds `X-Agent-Run` and `X-Agent-Chat` (`main` for the main chat) to what the
  server receives, beside `X-Agent-Sandbox`. Any other call has neither: one of a service of the
  sandbox, of a process an ended run left behind, through a runner of an older release. The gateway
  removes both headers from what the sandbox sends. What they are good for: the sandbox comes from the
  certificate and cannot be forged; the run is what the pod says, so a process in the sandbox can name
  another run of the same sandbox that is in progress, and never one of another sandbox. Use them to
  tell conversations apart, not as a right one chat has and another has not.
- **OpenCode** (`command: opencode acp`, `examples/catalog/environment-opencode-acp.yaml`) is an
  ACP agent itself: it loads sessions (a conversation continues across runs), takes the MCP
  connections over HTTP and needs no `auth_method` with a provider key in its environment. Its
  configuration, permission rules included, is `OPENCODE_CONFIG_CONTENT`, which takes precedence
  over an `opencode.json` in the repository (a harness file would not: a repository could point
  the provider past the bridge or lift the rules). OpenCode 2 no longer reads
  `OPENCODE_PERMISSION`: a profile written for 1.x must move its rules there. With the rules at
  `ask`, every edit and shell command reaches `permissions` and the run's output. A rejected
  request ends the turn, not the conversation. One of OpenCode's own tools stays in spite of the
  `opencode_*` rule: `opencode_worktree_remove` asks under `edit`, so it is offered, asked for and
  recorded like an edit (no setting of 2.6.7 we tried hides it). `webfetch`, `websearch`,
  subagents and the tools that act outside the workspace are denied, and `autoupdate` off, `share` disabled,
  `OPENCODE_DISABLE_MODELS_FETCH`, `OPENCODE_DISABLE_LSP_DOWNLOAD` and
  `OPENCODE_DISABLE_CLAUDE_CODE` keep it from egress and configuration a pod has no use for.
  The repository is code to work on, not configuration: `OPENCODE_DISABLE_PROJECT_CONFIG` keeps
  its `opencode.json`, `.opencode/` (agents, plugins, commands) and instruction files out (its
  `AGENTS.md` is named in `instructions` again, as text), and `OPENCODE_CONFIG_DIR` names an empty
  directory of the image instead of the agent's home. This holds from 2.6.0 on; **1.19.5 runs a
  plugin from the repository's `.opencode/plugins` without asking, `--pure` or not**. OpenCode 2
  has no `--pure`.
  **Limit:** `opencode acp` serves its own HTTP API on the pod's loopback without a password
  (`OPENCODE_SERVER_PASSWORD` unset), and the agent's shell runs as the same user with the same
  environment, so a password would not keep it out either: the agent can answer its own
  permission requests there. With OpenCode, `permissions: deny` is not a boundary against the
  agent itself; the pod, its policy and the gateway are.
  After an approved edit OpenCode tells the client through `fs/write_text_file` although the
  runner declares no file system: the runner answers success and writes nothing (the file is
  already on disk). Its Anthropic provider's `baseURL` is the gateway bridge: OpenCode cannot
  present the pod's client certificate itself.
- **Hermes Agent** (`command: hermes acp`, `examples/catalog/environment-hermes-acp.yaml`) runs
  from its own image, `agent-hermes`: the official Hermes image pinned by digest
  (`HERMES_IMAGE` in `hack/ci/versions.env`) with agent-init, agent-runner, the network lock and
  user 1000 added (`images/agent-hermes/Dockerfile`). Hermes ships as that image, not as a
  package the default agent image could install. The admin publishes it as a version of the
  agent catalogue (`agent.versions.hermes: …/agent-hermes:sha-…@sha256:…`) and the profile names
  `image: hermes`. `HERMES_HOME` is `~/.hermes` on the workspace volume (config, sessions,
  memory, skills survive restarts); its configuration is a harness file, `.hermes/config.yaml`:
  `approvals.mode: off` with `permissions: allow` (its default, `smart`, lets a model decide, so a
  deny profile would not be obeyed; a deny profile sets `manual`), the remote model catalogue,
  lazy installs, adopting other agents' logins from the home directory (`auth.adopt_external_logins`),
  LSP downloads, plugin update checks, remote connectors, password-manager vaults and the
  toolsets that reach outside the pod or run in the background (web, browser, connections, cron,
  kanban, media generation) off. Hermes takes MCP servers over HTTP without
  declaring it: the profile says `mcp: always`. Hermes's own login is interactive and not used:
  the provider key is a placeholder in `env`, and `ANTHROPIC_BASE_URL` (read from the environment
  only) is the gateway bridge (Hermes's httpx client cannot present the pod's client certificate).
- **Checked offline in CI.** `hack/ci/images.sh` runs the ACP smoke tests inside the built
  images with no network: the shipped Codex, OpenCode and Hermes profiles open a session with
  the real agent in the profile's mode (the agent must accept it), and OpenCode's and Hermes's
  are loaded again by a second process (the next run); claude-agent-acp must take the
  instructions as its system prompt and the profile's mode.
  Each also makes a real model call through the runner against a test gateway that requires the
  pod's client certificate: OpenCode's and Hermes's answers come back into the transcript,
  Codex's request arrives at `/v1/responses` with the certificate. OpenCode's and Hermes's model
  calls must carry the definition's instructions in their system prompt (file, environment hint)
  and in none of their messages.
- **Long lines.** For every harness, an output line over 1 MiB is replaced by a
  `[agent-runner] dropped an output line …` notice and reading goes on, so the harness never
  blocks on a reader that gave up.
- **The runner offers no file system or terminal** to the agent (client capabilities have none):
  the agent uses its own tools inside the pod, under the pod's network lock.
- **Claude Code's hooks.** The agent image's managed settings
  (`/etc/claude-code/managed-settings.json`, which no user or repository settings override) allow
  only managed hooks: a repository's `.claude/settings.json` cannot run commands from hooks past
  the permission requests the runner answers and records.

### `/` and `@` in a client

A web chat or another backend builds the same experience as an agent at a terminal from what the
platform already sends; the platform has no completion endpoints (a picker would call them on
every keystroke):

- **`/`** lists the agent's commands from the latest `commands` turn (its `data.commands`: name,
  description, hint for the argument) next to the client's own. A message `/compact` or
  `/review main` reaches the agent as that command; any other text that starts with `/` reaches
  it as text.
- **`@`** picks a workspace file from `GET /v1/sandboxes/{id}/files` (search it as the user
  types); the message is sent with the chosen paths in `attachments` (relative to `/workspace`).
  The agent gets them as files (resource links).
- **Requests** are `request` turns to show (options, a form from its schema, a link) and answer
  with `POST /requests/{request_id}`; `resolved` turns close them.

`sandboxctl chat` is the reference: `/` or `/help` lists both kinds of commands, `@path` in a
message attaches that file, `/reply <number>` (a permission), `/reply field=value …` (a form),
`/reply` (a link done), `/decline` and `/cancel` answer the latest open request (or
`/reply req_… …` a given one).

### The transcript

`GET /messages` derives the conversation from the sandbox's event stream, so it survives
restarts and replicas and needs no second store. Each turn is `{id, run_id, role, text, at}`:

| role        | source                                                                           |
|-------------|----------------------------------------------------------------------------------|
| `user`      | `run.queued` (the task or the message a run was created with), `input` events    |
| `assistant` | text blocks of Claude Code `assistant` lines; Codex `agent_message` items        |
| `tool`      | tool calls (`tool_use` blocks): the tool name                                    |
| `tool_update` | progress and result of a tool call, only with `?tools=full`                    |
| `system`    | run boundaries: `run done` / `run failed` / `run cancelled`, a rollout resume, a run that carries messages the previous one never took; `acp.session_reset` (in `data`): the earlier session could not be continued and the agent started a new one; `acp.undelivered` (in `data`): messages the agent did not get, or may not have (below) |
| `log`       | any other harness output line, only with `?raw=true`                             |

`id` is the event the turn came from; `?after=<id>` and the SSE `Last-Event-ID` continue from
there, and `X-Next-Cursor` on a page is the last event scanned (turns are a subset of events).

**Which message is it about?** One run holds many messages, so `run_id` does not say. Whatever an ACP agent
writes during a turn has `turn: {n, message_ids, resumes}` (also `log` lines, so `acp.turn_start` and
`acp.turn_end` of `?raw=true`; a `partial` frame has `turn_n`). A message is answered by the lines that name its
`message_id`, and its answer is over at the `acp.turn_end` that names it. This holds from any cursor and on any
replica: nothing before it has to be read. Four things to know:

- After a forced rollout the interrupted turn goes on in a new run. Its lines have `resumes`, the interrupted
  run, and the `message_ids` of the interrupted turn: it is the rest of the same answer, not a new one. The run
  is there once the old pod is gone: until then the interrupted run is `cancelled` and the sandbox
  `stopping`, then `waking`. With `resume: false` in the rollout nothing goes on.
- A message that joins a turn by steering is named from that line on, beside the ones before it.
- When an agent ends its turn on a refusal and the runner has it go on, the next turn (`n` + 1) has the same
  `message_ids`; the one before it ended with `stop_reason: cancelled`.
- Without `turn` (another harness, a sandbox whose agent image is older) it is not known: go by the order.

With `?partial=true` the stream also carries the text an ACP agent is writing, up to four times a
second, less often as it gets long: `event: partial` with `{run_id, turn_n, message_key, kind, offset, text}`, `kind` being `message` or
`thought`. The client keeps the first `offset` characters (code points, not UTF-16 units) of the draft
`message_key` and appends `text`; `offset: 0` starts it anew. The `assistant` turn with the same
`message_key` replaces the draft; a frame that still comes under that key is to be ignored. A thought has no turn: another draft or `done: true` ends it.
These frames have no `id`, so `Last-Event-ID` stays at the last turn, and a new connection gets the
draft from its beginning. A draft is not an event: it is one row per run, overwritten
(`run_partials`), it may be lost, and past 65536 characters the rest comes with the turn. A runner or
a harness that sends none (`stream-json`, `args`) leaves the stream as it is without the parameter,
and so does `sandbox.partial_text: false`.

An accepted message (202) outlives the run it was sent to. When the pod goes away (a forced sleep, a
rollout, a lost node), the messages that never reached the runner become the next run. A sandbox left
asleep runs it at its next wake; the next message wakes it. After a lost pod the control plane starts
the next one by itself. When that does not come up either, the waiting run ends as `failed`: its
output says why (`[control plane] run not started: …`) and `acp.undelivered` names its messages with
`outcome: unprocessed`. What was handed to the runner but not
confirmed by the agent is not sent again, since it might arrive twice: the conversation gets
`acp.undelivered` with `outcome: unconfirmed` and the ids of those turns in `messages` (none when the
runner is of a release that does not say). A run cancelled by a person is not carried on: what the
agent never got is named with `outcome: unprocessed`.

## Workspace files

The pod's workspace is a volume only the pod can see, so file operations are performed by
the runner on request. The control plane never execs into pods and the pod keeps its network
lock: everything travels over the existing mTLS agent API.

```
client ── GET /files?path=repo ──▶ sandboxd ── fs.request event ──▶ (event stream)
                                              ◀── fs.result event ──  agent-runner polls
                                                                       /agent/fs/requests,
                                                                       performs the operation,
                                                                       POST /agent/fs/results
```

- **list** returns entries (`path`, `type`, `size`, `mod_time`) below `path`, `depth` levels deep
  (1..8, at most 5000 entries, `truncated` when cut).
- **read** has the runner upload the file to a transfer blob (`POST /agent/blobs`, 25 MiB
  limit); the API streams it back with the detected content type and deletes the blob.
- **write** stores the body as a transfer blob first; the runner fetches it
  (`GET /agent/blobs/{name}`) and writes the file atomically, creating parent directories.
  A file that exists keeps its permissions; a new one gets `?mode=` (octal, `0644` without it).
  `PUT /files/content` and message attachments use it. An attachment is always a new file in
  `uploads/`, mode 0600: when `a.txt` is taken it becomes `a-2.txt`, and `files` in the answer says so.

Paths are relative to `/workspace` (a leading `/workspace/` is accepted). Every operation is
performed through `os.Root` opened on the workspace: a path with a `..` segment is refused
outright, and a symlink that leaves the workspace, whether the file itself or any directory on
the way, including a parent that does not exist yet for a new file, is refused by the kernel-side
check at every step. Relative symlinks that stay inside the workspace work; absolute symlinks are
treated as relative to the workspace root (so a link to `/workspace/x` or to anything outside
does not resolve). Writing onto a symlink replaces the link with a regular file inside the
workspace and never touches its target. Transfer blob names are confined to the sandbox that
owns them (`fs/<sandbox>/…`): a pod can neither read another sandbox's upload nor answer another
sandbox's request, and uncollected blobs are purged after an hour.

Delivery is at-least-once in both directions. The runner moves its cursor past a request only
once its answer was acknowledged; an answer lost to a transient failure is retried with
backoff, and a request still unanswered is served again by the next poll (the control plane
lists every unanswered request of the last ten minutes, however long the answered history before
it). The gateway side resolves only the connections of the host being requested, so a secret
missing for one external service never blocks the agent's calls to the control plane or to
other services.

**Versions.** A listing has a `version` for every file, `GET /files/content` has it as `ETag`: an
opaque string, another one after every write, replacement, renaming or change of permissions, by the
agent as well. It is made of the inode, its change time and the size, not of the content; two changes
within one tick of the kernel's clock (milliseconds) that keep the size may share one.

- `PUT /files/content` with `If-Match: "<version>"` replaces that version only, with
  `If-None-Match: *` it only creates. Otherwise 412 `version_mismatch` with the current `version`, and
  nothing is changed. A file that already holds the content sent is a success: a write whose answer
  was lost can be repeated.
- `DELETE /files?path=` deletes a file, a link itself or an empty directory, `recursive=true` a
  directory with everything in it. `If-Match` as above.
- `POST /files/move` with `{"from", "to", "version"}` renames a file, a link or a directory, never
  over something that exists (409 `target_exists`).

All three are allowed while a run is active; a version is what protects the agent's work and yours.

Between the check of a version and the replacement of the file there are microseconds in which the
agent, which writes past the API, may still write. That there is no file is decided by the kernel in
one step.

**A lost pod.** A deletion or a renaming is done by the runner it was handed to or not at all: a pod
that replaces it does not get the request, and nobody does it after the client has stopped waiting.
The client gets 504 `timeout`, not a 404 for its own deletion, and looks before it repeats.

**Limits** (`files` in the server's configuration): 25 MiB a file, 50 files and 200 MiB a message.
Contents on their way take at most `memory_bytes` of sandboxd's memory, a tenant's at most half; over
it a transfer waits a few seconds, then gets 503 with `Retry-After`. The runner does not hold them in
memory. Under a runner of an older release versions are absent, a file is read up to 16 MiB, and what
such a runner cannot do is 409 `runner_outdated`.

A file request on a sleeping sandbox wakes it (pass `?wake=false` to get 409 instead) and waits
up to three minutes for the pod; on a running sandbox the wait is one minute (504 on timeout).
Requests older than ten minutes are not served: whoever asked has stopped waiting.

## Git: history and state of the checkout

`/v1/sandboxes/{id}/git/…` looks at the repository a path of the workspace is in (`?path=`; without it
the sandbox's checkout), and brings it up to date. Commit, push and any other git are the agent's.

| Call | Answer |
| --- | --- |
| `GET /git/status` | branch, commit, origin without credentials, changed files, `ahead`/`behind` as last fetched |
| `GET /git/commits?limit=` | last commits of the checkout and of origin's default branch, `pushed` tells which |
| `GET /git/history?path=` | commits that changed a file, across renames, with its path in each |
| `GET /git/content?path=&rev=` | the file as it was in a commit |
| `GET /git/diff?path=&rev=` | what is not committed, unknown files as added; with `rev` what that commit changed. Cut after 1 MiB, `truncated` says so |
| `POST /git/pull` `{"path", "branch", "sha"}` | the branch goes forward to origin's, or to `sha` of it |

**No command of the repository runs.** The agent, or whoever wrote the repository, may have set hooks,
filters, textconv, external diffs, fsmonitor or a credential helper. The runner does not switch them
off one by one: git works in a git directory made for the request, with a configuration of the runner's
own, on the repository's objects and a copy of its index. A repository whose `.git`, objects or
alternates lead outside the workspace is refused (`unsupported_repository`).

**Pull** goes forward or changes nothing: 409 with `local_changes`, `diverged`, `other_branch`,
`commit_not_found`, `no_upstream`, `repository_busy`, `run_active`, `filters_in_use`. A file git does not
have counts as `local_changes` when an incoming one would take its place, an ignored one as well. A
commit that is there already is a success with `updated: false`, so the call can be repeated.

- It does not start while a run is active, and an open conversation is an active run until it is closed
  (`POST /messages/close`) or idle for long enough. A run that comes meanwhile waits for the pull.
- Origin is asked over https only and redirects are not followed, so credentials in its address go to
  its host alone; they are in no answer.
- Files behind a filter, as with git-lfs, are refused: the filter is a command, and without it they would
  have the wrong content.
- A pod that dies during a pull leaves files of both commits. A journal in the git directory names the
  two, and the next pull first puts back what the old one had written, then starts anew. A file with any
  other content was changed since: 409 `local_changes`, and it is left alone.

## Services: a server behind the preview

A dev server the agent starts itself ends with its run. One that is to stay is declared:

```sh
curl -X PUT $SANDBOXD_URL/v1/sandboxes/sb_1234/services/web -H "Authorization: Bearer $SANDBOXD_TOKEN" \
  -d '{"command": "npm run dev -- --host 0.0.0.0", "workdir": "repo", "port": 3000}'
sandboxctl preview sb_1234 -port 3000
```

The runner keeps the command running beside the runs, starts it with every pod of the sandbox (so
also after a sleep) and starts it again when it ends.

- **The command** stays in the foreground and listens on `port` on all addresses: the preview cannot
  reach `127.0.0.1`, where many dev servers listen unless told otherwise. `workdir` is a directory of
  the workspace, its root when absent. A sandbox has at most 3 services, one per port.
- **State** (`GET /v1/sandboxes/{id}/services/{name}`): `starting` until the port listens, then
  `running`; `stopped` while the sandbox has no pod. A command that ends is started again after 1, 2,
  4 and 8 seconds and is `failed` after five failures in a row (ten minutes of running wipe the
  count). It is `failed` at once when it listens on a loopback address only, or on nothing for ten
  minutes, or hangs up on every connection for as long. `error` says why, `log` has the last 32 KiB of output, the secrets the runner knows
  masked. The same `PUT` again starts a failed service again.
- **What a visitor sees.** From the wake of the sandbox until the port answers, one page that asks
  again by itself (503 with `Retry-After`). Of a `failed` service the page says only that it failed
  (502): reason and log are read through the API. Scripts, API calls and WebSockets get the same
  statuses with `{"error", "code"}` as JSON instead of a page. A silent port without a service, or
  of a service that runs, is a plain 502.
- **What wakes it.** With `wake_on_preview`, any request except a WebSocket: the page of a
  development server left open in a tab asks for one every second once its own is gone, and would
  never let the sandbox sleep. That tab connects again by itself when something else woke it.
- **The port is taken** when the agent already runs a server of its own on it: stop that one first.
- **Change and end.** A `PUT` with another body and a `DELETE` end the old process with everything it
  started (SIGTERM, SIGKILL ten seconds later) before anything new starts. Sleep, deletion and a
  rollout end the services with the pod.
- **Sleep.** Declaring a service wakes no sandbox and a running one keeps none awake: in a sandbox
  with services a request that leaves it counts as activity only during a run. Visits to the preview
  count as before.
- **Private.** `"private": true` keeps the service from any preview: opening one on its port, or making
  the service of an open preview private, is refused (409 `service_private`). A `PUT` without the field
  leaves it as it was: only `"private": false` ends it. It is reached with `/v1/sandboxes/{id}/services/{name}/proxy/{path}`, by
  the API's callers only, as any other service is. The service gets neither the caller's `Authorization`
  nor cookies; its answers carry `X-Service-Response: 1`, the API's own errors do not. A sandbox that does
  not run is 409 `sandbox_not_running`, a silent port 502 `service_not_listening`. During
  an upgrade the database holds the rule, for replicas of an older release too: such a one answers a
  body with `private` 400, leaves the flag alone and cannot open a preview on the port (500).
- **Ports.** `GET /v1/sandboxes/{id}/ports` lists what listens in the running sandbox, declared or not:
  `port`, `address`, `public` (beyond loopback) and the `service` it is of.
- **Rights.** A service has the uid, the network policy and the environment of the agent's processes,
  without the variables that configure the runner and the harness. Because the uid is the same, the
  agent can stop a service or change the code it runs; it cannot make a process of its own pass for
  one, and what it leaves running still ends with the run.
- **Releases.** A pod whose agent image has no services yet is said to be so: `PUT` answers 409
  `runner_outdated`, and a declared service is `failed` with the reason.

**Docker Compose** (sandboxes with Docker). A project that is to stay is a service whose command is
`docker compose up`, in the foreground: it comes up again after a sleep, and a change or a `DELETE`
stops its containers. `port` is the published one, and the service is `running` when the container
behind it takes connections, not when the engine does. Keep a container's `stop_grace_period` at
the default of ten seconds or below: a longer stop outlasts the service's, and the next start finds
the port still taken. `docker compose up -d` is for the agent's own use within a conversation: such
containers outlive the run, are gone after a sleep, and as a service's command it only ends again
and again.

## Design notes

- No new transport. Messages, control (`run.close`) and file operations are events in the
  sandbox's stream, which already fans out across replicas (PostgreSQL LISTEN/NOTIFY) and is
  already what the runner long-polls. A request works whichever replica the pod talks to.
- The transcript is a projection of the stream (`internal/harness` parses the turns), not a
  table: nothing to migrate or keep consistent, and the raw stream stays available.
- The harness decides what "continuity" means. The platform captures the session id, knows
  how to hand a message in (`input` mode) and how to resume (`resume_command`); the profile
  author picks the commands. Claude Code gets a live multi-turn conversation; a harness without
  streaming input still gets a continuous conversation through resume runs.
- Every file operation goes through the same access check as the sandbox itself (the tenant's
  token or the admin's) and leaves no copy of the content in the control plane once delivered.
