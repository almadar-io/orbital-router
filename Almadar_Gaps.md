<!-- Gap ledger for this repo: the source of truth for its open gaps. -->
# orbital-router — open gaps

Every open gap this repo owns lives here. This file is the source of truth; the monorepo's `docs/Almadar_Gaps.md` only rolls it up.

- **One entry per gap:** `- **<code>** — <what is wrong and where>. <owning package> [mechanical|architectural] — <evidence, prevention rung>`.
- **Codes:** new gaps use this repo's prefix `G-ORBITAL-ROUTER-`. Take the "Next code" below, then bump it in the same edit. Codes are never reused or renamed.
- **Close by deleting.** Remove the entry in the same commit as the fix.

Next code: `G-ORBITAL-ROUTER-002`

- **G-ORBITAL-ROUTER-001** [architectural] — The router has no consumer: no crate in the workspace depends on it and no integration test runs it, so a kernel change can break cross-instance delivery without any gate noticing (the P-058 integration tests passed without touching it). It also keeps its own per-instance mailboxes and pump (`src/router.rs` `State`, `pumping`) beside the kernel's owner mailboxes; on the erlang line each envelope it hands over (`RuntimeKernel::dispatch_envelope`) is a message to the program's mailbox that its host thread waits on, so the two queues compose, but which one owns cross-instance order (Sandbox Contracts 1 and 4, EXEC-QUEUE-8/9) is not written against the erlang model. Checked 2026-12-03: `cargo test -p orbital-router` passes (20) on the erlang core. orbital-router. Prevention rung: (3) an integration test that delivers across two kernels through the router. Severity: medium. Root cause: periphery.
