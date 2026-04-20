# NFT Ownership Sync Service — Architecture Note

**Approach:** Idempotent state machine driven by monotonic chain events, with stale-event quarantine and deterministic reconciliation.

**Distinguishing stance vs. cohort:** Most submissions will optimize for *detection latency* (push-first, act-fast). This design optimizes for *convergence correctness under reorder, replay, and partial-chain visibility*. Every write is a pure function of (current_state, event_version_key); no observed event can degrade a newer truth.

---

## 1. Problem Framing

The task platform grants users credit for holding or transferring specific NFTs. Users frequently move NFTs off-platform (OpenSea, Blur, direct transfers, bridges). The service must:

1. Observe public on-chain trade/transfer activity for watched collections.
2. Detect ownership deltas relevant to active tasks.
3. Propose — never silently apply — status updates to the task platform, with enough context for safe acceptance or rejection.

The hard part is not detection; it is being correct in the face of chain reorgs, ingestion retries, late indexer backfills, and events that arrive *after* a newer event has already been processed.

---

## 2. Flow Map

```
┌─────────────────────┐     ┌──────────────────┐     ┌─────────────────────┐
│ Chain Indexers      │     │ Mempool / Push   │     │ Periodic Backfill   │
│ (Alchemy, QuickNode,│     │ Feeds            │     │ Reconciler          │
│  self-hosted node)  │     │                  │     │ (cron, per-asset)   │
└──────────┬──────────┘     └────────┬─────────┘     └──────────┬──────────┘
           │                         │                          │
           └─────────┬───────────────┴──────────┬───────────────┘
                     ▼                          ▼
           ┌──────────────────────────────────────────┐
           │ Ingestion Gateway                        │
           │ • normalize to RawTransferEvent          │
           │ • assign version_key (block, log_idx)    │
           │ • dedupe by event_id hash                │
           └──────────────────┬───────────────────────┘
                              ▼
           ┌──────────────────────────────────────────┐
           │ Event Log (append-only, partitioned      │
           │ by collection_id; retention ≥ 30d)       │
           └──────────────────┬───────────────────────┘
                              ▼
           ┌──────────────────────────────────────────┐
           │ Ownership State Machine                  │
           │ transition(current, event) →             │
           │   { accept | ignore_stale | quarantine } │
           │ keyed on (chain, contract, token_id)     │
           └──────────────────┬───────────────────────┘
                              ▼
           ┌──────────────────────────────────────────┐
           │ Task Relevance Filter                    │
           │ joins ownership delta ↔ active tasks     │
           └──────────────────┬───────────────────────┘
                              ▼
           ┌──────────────────────────────────────────┐
           │ Status Update Proposer                   │
           │ emits StatusProposal (not a mutation)    │
           │ with evidence bundle + confidence tier   │
           └──────────────────┬───────────────────────┘
                              ▼
           ┌──────────────────────────────────────────┐
           │ Task Platform API (idempotent PUT by     │
           │ proposal_id; platform owns final commit) │
           └──────────────────────────────────────────┘

           ┌──────────────────────────────────────────┐
           │ Quarantine Queue ──► manual review or    │
           │                      delayed auto-retry  │
           └──────────────────────────────────────────┘
```

---

## 3. Typed Interface Sketches

TypeScript-style for readability; the contracts are language-agnostic.

```ts
// -----------------------------------------------------------------
// Version key — the backbone of idempotency and stale-event rejection
// -----------------------------------------------------------------
type VersionKey = {
  chainId: number;
  blockNumber: bigint;
  logIndex: number;   // position within block, tie-breaker
  finality: "pending" | "soft" | "final"; // N-confirmation tier
};

// Total ordering: (blockNumber, logIndex), with finality as metadata.
// A "final" event always dominates a "soft" event at the same key.

// -----------------------------------------------------------------
// Raw ingestion
// -----------------------------------------------------------------
type RawTransferEvent = {
  eventId: string;              // keccak(chainId, txHash, logIndex) — natural dedupe key
  version: VersionKey;
  contract: `0x${string}`;
  tokenId: string;              // string to survive uint256
  from: `0x${string}`;
  to: `0x${string}`;
  txHash: `0x${string}`;
  observedAt: number;           // unix ms, ingestion-side
  source: "indexer-a" | "indexer-b" | "node" | "backfill";
};

// -----------------------------------------------------------------
// Ownership state — one row per (chain, contract, tokenId)
// -----------------------------------------------------------------
type OwnershipState = {
  assetKey: string;             // `${chainId}:${contract}:${tokenId}`
  owner: `0x${string}`;
  lastAppliedVersion: VersionKey;
  lastAppliedEventId: string;
  confidence: "final" | "soft"; // downgrades are allowed only via reorg path
  updatedAt: number;
};

// -----------------------------------------------------------------
// Pure transition function — the core invariant
// -----------------------------------------------------------------
type TransitionOutcome =
  | { kind: "accept"; next: OwnershipState }
  | { kind: "ignore_stale"; reason: string; observed: VersionKey; current: VersionKey }
  | { kind: "quarantine"; reason: "reorg_suspected" | "gap_detected" | "from_mismatch" };

function transition(
  current: OwnershipState | null,
  event: RawTransferEvent
): TransitionOutcome;

// Rules, in order:
// 1. If current == null → accept (first sighting).
// 2. If event.version < current.lastAppliedVersion → ignore_stale.
//    (Late-arriving older event; never regress.)
// 3. If event.version == current.lastAppliedVersion:
//    - same eventId → ignore_stale (duplicate).
//    - different eventId at same key → quarantine (reorg suspected).
// 4. If event.version > current.lastAppliedVersion:
//    - if event.from != current.owner AND current.confidence == "final"
//        → quarantine (gap_detected — we missed something).
//    - else → accept.
// 5. Finality upgrade (same eventId, finality: soft → final) → accept,
//    updating only confidence; never re-emits a downstream proposal.

// -----------------------------------------------------------------
// Downstream proposal — never a direct mutation
// -----------------------------------------------------------------
type StatusProposal = {
  proposalId: string;           // deterministic: hash(taskId, assetKey, version)
  taskId: string;
  assetKey: string;
  proposedStatus: "ownership_retained" | "ownership_transferred" | "ownership_restored";
  evidence: {
    priorOwner: `0x${string}`;
    newOwner: `0x${string}`;
    txHash: `0x${string}`;
    version: VersionKey;
    observedSources: string[]; // multi-source agreement raises confidence
  };
  confidenceTier: "low" | "medium" | "high";
  supersedes?: string;          // prior proposalId this rolls forward
  emittedAt: number;
};

// -----------------------------------------------------------------
// Task platform contract (idempotent by proposalId)
// -----------------------------------------------------------------
interface TaskPlatformClient {
  submitProposal(p: StatusProposal): Promise<{
    accepted: boolean;
    appliedProposalId?: string; // platform echoes back the winning proposal
    reason?: string;
  }>;
}

// -----------------------------------------------------------------
// Reconciler — closes the stale-event recovery loop
// -----------------------------------------------------------------
interface Reconciler {
  // For each active task's asset, fetch authoritative current owner
  // from an independent source (archive node or second indexer) and
  // compare to OwnershipState. Divergence → synthesize a corrective
  // RawTransferEvent with finality="final" and source="backfill".
  reconcile(assetKey: string): Promise<"in_sync" | "corrected" | "quarantined">;
}
```

---

## 4. Risk Section

### 4.1 Scalability

The hot path is `transition()`, which is O(1) per event given a keyed lookup on `assetKey`. Partitioning the event log and state store by `assetKey` hash gives linear horizontal scaling; no cross-partition coordination is needed because the state machine is per-asset.

The expensive component is the reconciler, which is O(active_tasks). Mitigations: run it at a cadence inversely proportional to asset churn (hot assets every 5 min, cold every 6 h), and skip assets whose `lastAppliedVersion.finality == "final"` and whose last event is older than the reorg-depth threshold.

Event log retention is bounded at 30 days; anything older is either final or irrelevant. Cold storage archival is a non-blocking background job.

### 4.2 Duplicate Detection

Two layers. At ingestion, `eventId = keccak(chainId, txHash, logIndex)` is the natural dedupe key; a Bloom filter fronting a persistent set handles the 99% case cheaply. Second, inside `transition()`, rule 3a rejects any event whose `(version, eventId)` matches the last applied — this catches duplicates that slip past ingestion (e.g., from a second indexer source replaying history). The two-layer approach means dedupe correctness does not depend on the Bloom filter being lossless.

### 4.3 Replay Handling

The system must tolerate full replays of the event log — for bug fixes, schema migrations, or cold-start rebuilds. Because `transition()` is pure and the log is totally ordered by `VersionKey`, replaying from genesis produces the same final `OwnershipState` and the same sequence of `StatusProposal`s with the same deterministic `proposalId`s. The task platform's idempotency on `proposalId` means a replay produces zero duplicate status changes — accepted proposals are simply re-acknowledged.

A partial replay (e.g., from the last checkpoint) is safe for the same reason. The only state that needs resetting is the downstream "emitted" marker; proposals themselves are inert until the platform accepts them.

### 4.4 Rollback Safety

Two rollback scenarios to distinguish:

**Chain reorg.** When the same `VersionKey` shows two different `eventId`s, we quarantine rather than overwrite. Once finality is reached (N confirmations, chain-specific), the reconciler resolves the quarantine by fetching the canonical event and emitting a `StatusProposal` with `supersedes` pointing at any prior proposal. The task platform sees this as a corrective update, not a contradiction.

**Bad proposal.** Because we *propose* rather than mutate, the task platform is the rollback boundary. If a proposal was accepted in error, the remediation path is a new proposal with inverted semantics (e.g., `ownership_restored`) and a `supersedes` pointer. The service itself never issues deletes; the platform owns the final audit trail.

Crucially, `OwnershipState` is only ever advanced by `transition()`. There is no direct-write administrative path in the hot service — administrative corrections go through the same event log as synthetic `backfill` events, which keeps the replay property intact.

### 4.5 Stale-Event Recovery

This is the scenario the design explicitly centers. "Stale" here means an event that arrives after a later event for the same asset has already been applied — common causes include indexer lag, backfill races, and cross-source ordering skew.

Three mechanisms combine:

First, `transition()` rule 2 makes stale events *inert by construction* — they are logged and dropped, never applied. This means the system can tolerate arbitrary out-of-order delivery without corrupting state.

Second, rule 4's gap detection catches the dangerous case: an event whose `from` does not match the current `owner` and whose version is newer. This signals that we missed an intermediate event, and quarantining forces a reconciler pass rather than applying a transition that would paper over the gap.

Third, the reconciler runs independently of the event stream and reads ground truth from an alternate source. If it finds the service's `OwnershipState` diverges from chain reality, it synthesizes a `backfill`-sourced corrective event and feeds it back through the same state machine. This means stale-event recovery uses the same code path as normal operation — no separate recovery mode to keep correct.

The combination gives a liveness guarantee: even if the primary ingestion stream silently drops events for hours, the reconciler will eventually converge state and emit any missed proposals, each with a stable `proposalId` that the task platform deduplicates on.

---

## 5. What This Design Deliberately Does Not Do

- **No direct status mutation.** The service proposes; the platform commits. This keeps blast radius bounded and makes the platform the single source of truth for task state.
- **No optimistic application of pending events.** Soft-finality events are applied to state but gated from proposal emission above the `low` confidence tier until finality is reached.
- **No cross-asset transactions.** Every state transition is scoped to a single `assetKey`, which is what makes horizontal scaling and replay trivially correct.
