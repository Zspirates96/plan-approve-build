"use client";

import { IconCheckCircle } from "./icons";
import { decisionActionLabel, type QueuedDecision } from "@/lib/queue";

/** The queued decision's dispatch position (the thread page's queue-item read). */
export interface QueuedDecisionPosition {
  position: number;
  total: number;
}

/** The persistent receipt shown once a human decision has been registered but
 * before the dispatcher resumes the issue. It deliberately uses the NEUTRAL
 * surface: the issue no longer waits for human attention, it waits for a slot.
 * The decision controls stay mounted below — but CHANGING the registered
 * decision requires the queue to be stopped first (issue #46: the dispatcher
 * can consume the item on any tick; the copy names the protocol). */
export function DecisionRegisteredNote({
  decision,
  position,
  total,
}: QueuedDecisionPosition & { decision: QueuedDecision }) {
  const label = decisionActionLabel(decision.action);
  return (
    <div className="rounded-lg border border-border bg-muted/40 px-3 py-2">
      <p className="flex items-center gap-2 text-sm font-medium text-foreground">
        <IconCheckCircle size={15} className="shrink-0 text-success" aria-hidden="true" />
        <span>Decision registered: {label}</span>
      </p>
      <p className="mt-1 text-xs text-muted-foreground">
        Queued at position {position} of {total} — the pipeline resumes when a
        slot frees. To change this decision, stop the queue first (Stop queue
        on the banner above, or on the Issues page), then choose again below.
      </p>
    </div>
  );
}

/** The executing receipt (issue #14): the decision was chosen AND the
 * pipeline is executing it — the dispatcher consumed the queue item (or an
 * immediate stream resumed the thread) and the resume run is replaying the
 * decision node, while the state endpoint still carries the pre-decision
 * interrupt (the node's updates commit when the node RETURNS). Sibling of
 * DecisionRegisteredNote on the same NEUTRAL surface: the decision no
 * longer waits for a slot — it is being consumed — and no controls ship
 * with it, because a decision written during the window could be pruned by
 * the dispatcher (409/status guard) and lost without a trace. ``action`` is
 * null when the queue item's payload is already gone and no action was
 * registered for the thread (an immediate-stream entry path) — the copy
 * then names the decision without the action. */
export function DecisionExecutingNote({ action }: { action: string | null }) {
  const label = action ? decisionActionLabel(action) : null;
  return (
    <div
      className="rounded-lg border border-border bg-muted/40 px-3 py-2"
      data-decision-executing="true"
    >
      <p className="flex items-center gap-2 text-sm font-medium text-foreground">
        <IconCheckCircle size={15} className="shrink-0 text-success" aria-hidden="true" />
        <span>Decision executing{label ? `: ${label}` : ""}</span>
      </p>
      <p className="mt-1 text-xs text-muted-foreground">
        The pipeline is resuming with your decision — this page updates
        itself when the run&apos;s first checkpoint lands. No reload needed.
      </p>
    </div>
  );
}

/** Compact queue-table badge: names the registered decision instead of the old
 * ambiguous “resume queued” marker. */
export function QueuedDecisionBadge({
  decision,
  className = "",
}: {
  decision: QueuedDecision;
  className?: string;
}) {
  return (
    <span
      className={`inline-flex items-center gap-1 rounded-full bg-accent/15 px-2 py-0.5 text-xs font-medium text-accent ${className}`}
    >
      <IconCheckCircle size={12} aria-hidden="true" />
      Decision: {decisionActionLabel(decision.action)}
    </span>
  );
}
