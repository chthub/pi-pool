---
name: pi-pool
description: "Let Claude Code delegate work to other models. Hands execution work through pi to another model (for example GPT on a ChatGPT/Codex subscription) as a subagent. pi-pool chooses accounts by priority and quota, and on quota exhaustion or an expired login it switches accounts and continues the same session — no manual account management. Read when the user asks to have GPT/pi/codex/another model do work, delegate to pi, use pi as a subagent, check pi account quota, or add or adjust pi accounts. Triggers: pi-pool, pi subagent, delegate to pi, let GPT do it, codex worker, gpt worker, pi account, add account, switch account, quota rotation, 派给 pi, 让 GPT 做, 让 codex 做, pi 子代理, pi 账号, 加账号, 换账号, 额度轮换."
---

# pi-pool: let Claude Code delegate work to other models

Roles: Claude plans, writes the task brief, reviews the result, and reports. The model in pi executes. The `pi-pool` program chooses and switches accounts and waits for background jobs. The command is `pi-pool`. Its source lives in the same directory as this skill; run `pi-pool --help` for full usage.

## 1. When to delegate

- Delegate only when the user explicitly asks for another model to do the work, or has said in this session that execution work goes to pi by default. Otherwise do the work yourself.
- Good to delegate: searching many files or logs, writing code and tests to a clear spec, bulk mechanical edits, independent reviews.
- Keep for yourself: defining scope and conventions, interpreting results, reporting to the user, changes of a few lines, and anything irreversible (submitting or cancelling cluster jobs, deleting or overwriting outputs, git push).
- Never delegate work that needs aesthetic judgment (page styling, visual design, layout, color). Claude does that.

## 2. Dispatching

```bash
pi-pool run --task-file <brief> --cwd <repo root>            # default --size large
pi-pool run --prompt "short question" --size small -- --tools read,grep,find,ls   # read-only quick query
pi-pool run --session <ID prefix> --prompt "Acceptance command X failed, output: … please fix"
```

- Every run prints `[pi-pool] session=<ID>` as its first stderr line and again in the final summary. That ID (a unique prefix is enough) is what `--session`, `steer`, `followup`, `abort` and `show` take; `pi-pool ls` lists recent ones.
- Leave accounts alone: without `--account`, pi-pool picks by priority, quota, and running sessions, and on refusal switches accounts and continues the same session. Add `--account NAME` only when the user names an account.
- `--size`: use `small` for one question, one file, or a few turns (it prefers accounts that are nearly out of quota); otherwise leave the default, `large`. If unsure, omit it.
- Write the brief to this session's scratchpad. The template is `assets/task_template.md` in this directory. pi cannot see this conversation, so give it the full background.
- If the task may involve waiting (a long command, a cluster job that was already submitted), put this in the brief for pi; the template has it under "Waiting": wait with one background bash call (a loop that checks for the completion marker; pi is notified automatically when it ends), so that messages the dispatcher adds meanwhile reach pi at once; do not wrap the wait in a codemode script or a foreground loop that turns it into one long tool call.
- `--cwd` decides which AGENTS.md files pi reads. Cite project rules by location rather than copying them. A resumed session automatically returns to its first directory.
- pi loads the user's extensions and skills by default. For read-only tasks add `-- --tools read,grep,find,ls`. Arguments after `--` apply to that run only: repeat them on every `--session` run that must stay read-only.
- Model choice: for writing code, searching, and analysis, use the account's default model and add no flags. For planning decisions and reasoning on complex tasks, add `-- --model openai-codex/gpt-6.2-astra --thinking high`; do not use it for ordinary implementation.
- Start `pi-pool run` directly with Bash `run_in_background`. When the delegated work and its background jobs finish, `pi-pool run` exits on its own and Claude Code notifies you. Do not launch a separate waiting script, poll, or match process names to detect completion. A foreground Bash call that hits its timeout kills pi-pool and pi mid-task. Foreground is fine only for a `--size small` question you expect back within a minute or two.
- Leave the one-time reminder at the default of 1 hour unless the task has a different expected duration. For example, pass `--remind-after 2h` if up to 2 hours is normal. The minimum is `10m`; reaching it never stops the task.
- Independent tasks can run at the same time. Each one is its own session, and pi-pool spreads them across accounts. Never let two pi runs edit the same files.
- Read first, then act: when a fix or implementation follows a review, investigation, or diagnosis, continue the original session with `run --session <original>` rather than starting a new one that rereads the same files. Say at the top of the brief whether the earlier restrictions (for example read-only) still apply.

## 3. While it runs

- Do not watch the run or set up a separate monitor. Claude Code tells you when it exits; when the session inbox is available, `pi-pool` also sends one reminder if it is still running at the configured time. The reminder is not a completion notification. If it is relevant, first run `pi-pool show <ID>` to see whether pi is working or is waiting for a background command, and which one. Then, if you need more, read the tail of the output once and look for these lines:
  - `no events for …; tool X has been running for …`: the run may be stuck.
  - `warning: N tool calls failed in a row`.
  - `background jobs: …` or `pi stopped; waiting for background jobs before finishing`: pi is waiting for a command it moved to the background (for example a long test run, or a wait on a cluster job that was already submitted). This is normal. pi-pool will not exit, and there is no overall time limit.
  - `pi's last message: …`, right after the line above: what pi said when it stopped. Read it. If pi asked a question there, it is waiting for your answer, and the run cannot finish while its background command is still pending. Answer with `steer` or `followup`. The reminder carries the same text. If the message has a question mark, pi-pool also sends it to your inbox as soon as pi stops (`Session … may be waiting for your reply`); treat that notice as a prompt to read the message and reply if pi needs it, not as a completion.
- To change direction or add information, use `steer`/`followup`; do not kill the process:
  ```bash
  pi-pool steer <ID prefix> "Do X instead…"          # delivered after the current tool call
  pi-pool steer <ID prefix> --now "Stop, do X"       # aborts the current operation first
  pi-pool followup <ID prefix> "Afterwards, do Y"
  pi-pool abort <ID prefix>                          # stops the run; while waiting, also kills background jobs
  ```
  For long messages, write them to a file and pass `--file`. A message counts as sent only when the command reports `delivered`. pi's reply to it is printed only when the run ends; to read it sooner, run `pi-pool show <ID>` once pi has stopped. Exit code 1 means the run has ended; use `run --session` instead.
- `pi-pool ls` lists recent sessions; running ones show as `running(account)`, with a second line when the session has background jobs. `pi-pool show <ID>` shows the account used for each run, any error, background jobs killed at exit, the background-job state of a running session, totals (turns, tokens, tool-call counts, how many calls failed), and the answer so far.
- `pi-pool show <ID> --trace [N|all]` adds the last N steps (default 40), one line each: every tool call with its command or path, how long it took and `FAILED` plus the start of the error, the calls inside a `codemode` script, background job results, messages pi received, and what pi said. Use it to check what pi actually did (which commands ran, which files it changed, what failed) and where a running session is now.

## 4. Results

From the stdout summary, read only: the account path (for example `acct1(quota) → acct2`; `(quota)` and `(login)` mark the account that was refused), exit, stop, turns, time, tool-call counts, time spent waiting for background jobs, the session file path, and then the final answer after `---`. pi-pool keeps no copy of the event stream: the session file is pi's own record of the session (every message, tool call, tool result and error), and `pi-pool show <ID>` prints the last answer from it. Do not read the session file to find out what pi did: `pi-pool show <ID> --trace` gives that. Open the session file only when you need the full text of one tool result or message that the trace cut short. A `pi stderr (...)` line appears only when pi wrote to stderr, and gives the file that holds it.

Exit codes of `pi-pool run`: 0 success; 1 pi failed, or the run ended with `stop=error` or `stop=aborted` (see the error in the summary); 2 bad arguments; 75 no usable account. The `exit=` field in the summary is the pi process's own return code, which can be 0 when pi-pool exits 1.

- Exit code 75: tell the user what `pi-pool status` shows. Do not quietly take over a large task yourself.
- If the summary or stderr says `login expired; run pi-pool account login NAME`, pi-pool has already switched accounts and continued. Ask the user to run `! pi-pool account login NAME` in their terminal; device-code login needs the user.

## 5. Review

pi's final answer is only a lead.

- Rerun the acceptance commands yourself and read the real output.
- Go through `git diff` hunk by hunk and send back anything outside the task. Run the project's lint and type checks on changed code as usual.
- Check every number and list it reports with a command.
- If it does not pass, follow up with `--session` and paste the failing command and its output verbatim. If two or three rounds do not fix it, take over.
- When reporting to the user, say which parts pi did, which account it used, and what you verified yourself.

## 6. Accounts

`status`, `account list` and `doctor` only read; run them whenever you need them. Change accounts (`add`, `set`, `login`) only when the user asks.

```bash
pi-pool status                            # priority, 5h/7d remaining, tier, running sessions per account
pi-pool account list                      # accounts in the configuration
pi-pool account add NAME [--priority N]   # create the directory, link shared settings, log in by device code, save
pi-pool account set NAME --priority N | --enable | --disable
pi-pool account login NAME                # log in again after the login expired
pi-pool doctor                            # can this machine run it: pi, account logins, skill install
```

- Lower priority numbers are used first.
- `account add` and `account login` need the user to finish the login in a browser. Give the user the command to run with the `! ` prefix; do not run it yourself.
- New machine: clone the repository, run `install.sh`, then follow "Set up a new machine" in the README to add each account.

## 7. Limits

- **No sandbox.** pi runs with the user's permissions, and its bash can do anything. The "Do not" section of the brief must list files that must not change and commands that must not run (submitting or cancelling jobs, deleting outputs, git push). Use a git worktree when isolation is needed.
- pi's bash runs on the current machine and shares CPU and memory with this session. Keep heavy computation out of delegated tasks.
- After an account switch, the first turn on the new account recomputes the whole context and costs more quota. pi-pool therefore keeps the previous account whenever it can.

## 8. Improving pi-pool

Whenever something about pi-pool gets in your way or could work better — a confusing message, a missing option, a wrong or unclear line in this skill, an error it failed to recognize, a step you had to work around — tell the user in your report: what happened, and the change you suggest. Do not edit pi-pool's source or this skill yourself unless the user asks.
