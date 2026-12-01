# Task: <one-sentence goal>

## Background
<pi cannot see the conversation. Give only the context needed for the task: what the project is, why this work matters, relevant conventions.
Cite repository rules by location (for example "AGENTS.md §4"). pi reads the AGENTS.md files in the cwd and its parent directories automatically, so do not copy them.>

## Inputs
- `<path>`: <what it is; read-only or editable>

## Requirements
1. <Exact spec: function signatures, arguments, output format, edge cases, existing patterns to follow>
2. <…>

## Deliverables
- <file paths and formats>

## Do not
- Do not commit or push to git, submit or cancel cluster jobs, or delete or overwrite existing outputs.
- <Task-specific limits: files that must not change, large files not to load, computations longer than a given time>

## Waiting
When you have to wait for something (a long command, a cluster job that was already submitted), wait with one background bash call: a loop that checks for the completion marker and exits when it appears. You are notified automatically when it ends, and messages the dispatcher adds in the meantime reach you at once. Do not wrap the wait in a codemode script or a foreground loop that turns it into one long tool call.

## Acceptance (run these yourself first; the dispatcher will rerun them)
```bash
<commands, with the expected output or pass criteria>
```

## Final answer format
1. What you did (each changed file, one sentence each)
2. The acceptance commands and their real output (paste verbatim, do not summarize)
3. Anything unfinished or different from this brief
4. Open questions the dispatcher needs to decide
