# Reviewing another agent's change

Use this to review a change that another agent or person made, before it merges.

1. Read the whole diff, then the code around each changed line.
2. Run what the change claims to have run. Don't accept a claimed result that nobody has shown.
3. Check that a fix covers every sibling path, not only the one in the report. The same rule holds at every door and every form: server, cluster, in-process, memory and page (`tests/AGENTS.md`).
4. Check that logic is reused, not copied, and that each thing is defined once (`docs/agents/principles.md`, principle 9).
5. Check the gates (`docs/agents/gates.md`). Then check the `AGENTS.md` nearest to each changed file: the nearest one speaks for it.
6. Check the invariants of the topic the change touches, in `docs/agents/invariants/`. Each area's `AGENTS.md` lists its topics.
7. Write down what was checked, finding by finding. Give each finding its file and line.
8. Send back what isn't right. Don't fix it quietly. Accept and merge only what the reviewer would have written.
