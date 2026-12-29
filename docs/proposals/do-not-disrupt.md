---
title: Protecting Pods and Nodes from Voluntary Disruption
authors:
  - "@jwcesign"
creation-date: 2026-12-29
---

# Protecting Pods and Nodes from Voluntary Disruption

## Background and motivation

A NodePool's cost optimization window opens at noon. Two training jobs run on
separate nodes, and each needs two hours to write its first checkpoint. The
job on node A started at 10:00 and has just saved its progress. The job on
node B started at 10:10. Replacing B now would cost that job an hour and
50 minutes of work, just ten minutes before its first checkpoint.

Even if the NodePool budget allows only one replacement during the window,
Kaptain could still choose B. Moving the window to 12:10 would help today,
but the next batch might start at a different time. Each Pod needs its own
**two-hour protection period**, measured from its `status.startTime`.

For services that take a long time to warm up, **the reason for a move**
matters. A team may accept a planned NodePool retirement while wanting to
avoid repeated warm-ups during cost optimization or drift correction. A
PodDisruptionBudget (PDB) limits how many replicas can be unavailable during
voluntary disruptions. It cannot distinguish between these reasons.

An administrator may also want to **keep one idle node ready** between
batches so the next batch can start without waiting for a new node. Extending
the idle timeout for the entire pool would keep other unused nodes running
at extra cost.

This proposal introduces the `kaptain.sh/do-not-disrupt` annotation to
control when Kaptain may voluntarily remove or replace a node. Workload
owners can set a duration or list the disruption reasons to block on a Pod.
Administrators can protect a Node directly. Other nodes in the same pool
remain subject to the existing rules.

### Goals

- Let workload owners block specific disruption reasons or protect a Pod
  for a fixed duration measured from `status.startTime`.
- Let administrators protect individual nodes, including idle nodes.
- Skip protected nodes during candidate selection so the disruption budget
  remains available to other nodes. Identify the blocking object in an event.

### Non-goals

- Change scheduling. Protected Pods remain eligible for Spot nodes, and
  protected nodes can still accept other workloads.
- Prevent cloud provider interruptions, manual drains such as `kubectl drain`,
  or direct deletion of a Node or NodeInstance.
- Change NodePool disruption rules, disruption budgets, or PDB semantics.

## Proposal

### User stories

#### Protect a training job for its first two hours

A training job has to start over if its Pod moves before the first
checkpoint. The workload owner sets the annotation to `"2h"` on the Job's
Pod template. Kaptain protects each Pod's node for two hours from that
Pod's `status.startTime`. Once protection expires, Kaptain can evaluate
the node again.

#### Avoid repeated service warm-ups

A service reloads its data every time it moves. The service owner sets
`"Cheaper,Drifted"` on the Deployment's Pod template to block moves for cost
optimization and drift correction. The team can still participate in a
planned NodePool retirement without editing the Deployment.

#### Keep an idle node ready for the next batch

An administrator sets `"Empty"` on node A before a batch finishes. Five
minutes later, nodes A, B, and C all meet the NodePool's idle threshold.
Kaptain skips A when reclaiming empty nodes and can remove B and C as the
budget allows. Other disruption reasons remain unaffected.

### Risks and mitigations

| Risk | Mitigation |
| --- | --- |
| One long-running Pod blocks node removal or replacement indefinitely. | Use a duration or list only the reasons to block. A Node event identifies the blocker. |
| A misspelled reason leaves a workload unprotected. | Check reason names before deployment. When Kaptain evaluates the node, it reports a warning on the object with the invalid annotation. |
| A Pod gains protection after a move has started. | Recheck protection before deletion. A replacement that has already launched may consume extra capacity until it is reused or removed. |

## Design details

### Annotation and values

Kaptain reads `metadata.annotations` on Nodes and Pods. Deployments and
Jobs can pass the annotation to Pods through their Pod templates. Custom
resources work the same way if their controllers copy the annotation to
the Pods they create.

```yaml
spec:
  template:
    metadata:
      annotations:
        kaptain.sh/do-not-disrupt: "Cheaper,Drifted"
```

| Value | Applies to | Effect |
| --- | --- | --- |
| Absent or `"false"` | Pod, Node | This object adds no protection. |
| `"true"` | Pod, Node | Block all voluntary disruptions initiated by Kaptain. |
| `"2h"`, `"1h30m"` | Pod only | Block all voluntary disruptions initiated by Kaptain until the duration expires. |
| `"Empty"`, `"Cheaper"`, `"Drifted"`, `"Retiring"` | Pod, Node | Block the specified reason. |
| `"Cheaper, Drifted"` | Pod, Node | Block any reason in the comma-separated list. |

Reason names are case-sensitive. Whitespace around entries, order, and
duplicates do not affect matching. Use `"true"` to block all reasons.
The NodePool rule value `"All"` is invalid in this annotation.

**Kaptain ignores the entire annotation if any entry is invalid.** For
example, `"Cheaper,Drift"` fails to block even `Cheaper` because `Drift` is
invalid. Use `"Cheaper,Drifted"` to block both reasons.

Empty values, empty list entries, mixed formats such as `"Empty,2h"`, and
durations on Nodes are also invalid.

### When protection ends

Kaptain adds the duration to the Pod's `status.startTime` to calculate the
deadline. For example, if `status.startTime` is 10:00 and the owner adds
`"2h"` at 11:30, protection still expires at noon. The time when the Pod
becomes Ready has no effect on the deadline.

If a bound Pod has a positive duration but no `status.startTime`, Kaptain
protects its node until it can calculate the deadline. A duration of `"0s"`
provides no protection.

Kaptain ignores a Pod's annotation once the Pod reaches `Succeeded` or
`Failed`.

### How Node and Pod protection interact

The same rules apply to empty node removal (`Empty`), cost optimization
(`Cheaper`), drift replacement (`Drifted`), and NodePool retirement
(`Retiring`).

**Kaptain skips a node for a given reason if the Node or any unfinished Pod
bound to it blocks that reason.** A value of `"true"` or an active protection
period blocks all reasons. A list blocks only the reasons it names.

Consider node A running a training Pod and a service Pod.

| Object | Annotation value | Operation blocked |
| --- | --- | --- |
| Node A | `"Drifted"` | Replacing A to correct configuration drift |
| Training Pod | `"Cheaper"` | Removing or replacing A to reduce cost |
| Service Pod | `"false"` | None |

If Kaptain considers removing A to reduce cost, the training Pod blocks
the move. Both Pods stay on A. The service Pod's `"false"` cannot override
the training Pod's protection.

**Setting `"false"` clears protection only on that object.** Changing node A's
annotation from `"Drifted"` to `"false"` lets Kaptain reconsider A for drift
replacement. The training Pod still blocks cost optimization until its
annotation is removed or the Pod finishes.

Once protection ends, NodePool rules and budgets still apply. If a move
requires evictions, Kaptain must also check that PDBs allow them and that
the affected Pods have suitable destinations.

DaemonSet Pods and mirror Pods normally do not affect whether a node counts
as empty. Their explicit protection still applies. For example, if the only
Pod left on a node is a DaemonSet Pod annotated with `"true"`, Kaptain skips
that node during empty node removal.

### When the controller checks protection

1. **During candidate selection**, exclude protected source nodes before
   simulating placement, reserving budget, or launching replacements. Check
   each source in a multi-node plan.
2. **During execution**, read the live Node and Pods again after applying the
   disruption taint and before requesting deletion. If a Pod gains protection
   while a replacement is starting, recheck the Pod once the replacement is
   ready.
3. **If the recheck finds protection**, cancel the affected operation, clear
   the disruption marker and taint, and release the budget reservation.
   Leave other taints in place.

An annotation added between the final read and the deletion request may
arrive too late to prevent deletion. Critical workloads should declare
protection when their Pods are created.

### Events

| Event | Reported on | Details |
| --- | --- | --- |
| `DisruptionBlocked` (Normal) | Node | The disruption reason, the blocking Node or Pod, and the protection deadline when known |
| `InvalidDoNotDisrupt` (Warning) | Pod or Node with the invalid annotation | Kaptain ignored the annotation. |

For each node and reason, Kaptain reports one blocker. If the Node
itself blocks the disruption, the event names the Node. Otherwise, the event
names the first matching Pod ordered by namespace and name. All matching
objects still protect the node.

The controller rate-limits events and suppresses duplicates during candidate
evaluation. If delivery fails or an event is deferred, the controller can
retry on a later scan while the condition persists. Event delivery does
not affect protection decisions.

### Compatibility

**When neither a Node nor any of its Pods carries the annotation, node
removal and replacement behavior stays unchanged.** The proposal requires
no changes to existing NodePool configuration, CRDs, or RBAC permissions
and no data migration.

If a cluster already uses `kaptain.sh/do-not-disrupt`, Kaptain will interpret
existing values under these rules after an upgrade. Review those annotations
before upgrading because valid values may delay node removal or replacement.

### Test plan

- In **controller unit tests**, verify reason matching, invalid annotations,
  and duration handling when `status.startTime` is missing, during the
  protection period, and at expiry. Check that identical events are
  suppressed and failed deliveries can be retried.
- In **end-to-end tests on kind**, apply protection to a Node, a regular Pod,
  and a DaemonSet Pod in the same pool. Verify that each can block a
  matching disruption, that `"false"` on another object cannot override it,
  and that unprotected nodes remain eligible for removal.
- To test **protection during a move**, annotate a source Pod while waiting
  for replacement capacity. On revalidation, verify that the controller
  cancels the move, keeps the source Pod running, and releases the budget
  reservation. Confirm that Kaptain can evaluate the node again once
  protection expires.
