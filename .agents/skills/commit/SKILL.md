---
name: commit
description: Review and commit snapcast-rs changes with a detailed message without AI attribution. Push when the user requests the commit-and-push workflow.
---

# Commit changes

This repository contains the Rust Snapcast workspace and the Go client in `snapclient-go/`. Follow any applicable repository instructions and the verification rules below.

Invoking `$commit` requests the commit-and-push workflow unless the user says
local-only. Honor narrower instructions: a request for only a local commit
does not authorize pushing. Creating or editing this skill does not authorize
any commit, push or release operation.

## Review scope and check changes

1. Read `git status --short --branch`, `git diff`, and `git diff --cached`.
   Inspect relevant untracked files too; they are absent from ordinary diff.
   Establish what belongs in the requested commit before changing the index.
2. If the user already staged changes, preserve that boundary unless asked
   to include more. Do not unstage, discard or incorporate unrelated work.
   For partially staged files, avoid staging the whole file just to include
   formatting changes. Resolve genuinely ambiguous scope before committing.
3. Check the proposed content. For Go client changes, review `gofmt` output
   and run `make lint`, `go test ./...`, and `go build ./...` from
   `snapclient-go/`. Review Rust changes statically and skip Rust compilation,
   lint builds, and tests. For shell changes, use `bash -n` on the changed
   Bash scripts. Run `git diff --check` and `git diff --cached --check`.
4. Exclude build output (including `target/` and local Go binaries), private
   keys, credentials, and unrelated local files. Flag any such files already
   staged without changing the user's index.


## Go review

Write Go like an experienced Go engineer. Prefer straightforward, idiomatic
code over elaborate abstraction and patterns borrowed from Java, Python, or
enterprise OOP.

- Prefer concrete types, small consumer-defined interfaces, and the standard
  library. Verify package APIs against `go doc`, `gopls`, or their source.
- Bound goroutine lifetimes and concurrency. Propagate `context.Context`, give
  HTTP requests deadlines, and have the sending side own channel closure.
- Use `errors.Is` and `errors.As` for error matching. Pass loggers and state
  explicitly when their lifetime belongs to an instance. Fix the underlying
  lint issue and handle errors where the caller can act on them.
- Synchronize tests explicitly and exercise real implementations where practical.
  Use benchmarks and `pprof` to justify optimizations.

## Stage and commit

When nothing is staged, stage the relevant modified/new/deleted paths explicitly
with `git add -- <paths>`. Avoid blanket staging that absorbs unrelated files.
When the index is already populated, add further paths only within the user's
stated scope. Inspect the final staged diff, including moves and new files.
If there is no relevant change, report that rather than creating an empty commit.

Write a detailed message based only on the staged diff:

- Use a concise Conventional Commits subject, such as `fix: handle stream reconnects`.
- Explain what changed and why in the body; use bullets for distinct changes.
- Include meaningful verification or known limitations when useful.
- Exclude conversational history, abandoned attempts and unsupported claims.
- Do not include AI attribution, generated-by lines or AI co-author trailers.

Write the exact message to a temporary UTF-8 file, then run
`git commit --file <message-file>` so newlines are preserved without shell
interpolation. Preserve hooks and signing configuration. If a hook changes
files or fails, inspect the result and resolve it within scope; do not bypass
hooks or amend an unrelated existing commit.

## Push and confirm

For an authorized commit-and-push workflow, push after committing. Inspect
the current branch and upstream first; use `git push` when tracking is configured.
If no upstream exists, use `git push -u origin <current-branch>` only when
`origin` is the intended destination. Detached HEAD or an ambiguous destination
needs clarification before pushing.

If push fails, retain the local commit and report the actual error. Do not
force-push, rebase, reset, merge or retry with different remote/ref settings
without authorization for that recovery. A push does not authorize running
release helpers or publishing a release.

After completion inspect `git log -1` and `git status --short --branch`.
Report the commit hash/subject, checks actually run, push outcome (or local-only
status), and any remaining changes. Never imply a failed push succeeded.
