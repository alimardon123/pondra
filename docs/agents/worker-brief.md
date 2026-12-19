# A brief a coding agent can do alone

Use this to write a brief for a coding worker. The brief is the worker's only context, so it must stand on its own.

1. State the goal in a sentence or two.
2. List the files to read, with line numbers.
3. List what is already ruled out, so the worker doesn't repeat it.
4. Name the exact functions, constants and test names to add. Say what must not change.
5. Give one small piece per brief. Each worker gets its own worktree (`git worktree add`) or a branch off the task branch. Several workers can run in parallel.
6. Define done as the commands to run and the output to show. Ask for:
   - the failing run before the fix,
   - the passing run after it,
   - the output of `git diff --stat`,
   - nothing pushed.
7. Before the brief goes on, a second reviewer who didn't write it checks it: it is correct, complete, and true to `docs/agents/principles.md` (each thing defined once, reused instead of copied, small surfaces). Skip this check for a mechanical edit.
