# Retiring a NodePool in Stages

By [@jwcesign](https://github.com/jwcesign) · 2026-12-29

## Background and motivation

A platform team wants every new node to use an updated machine image
starting today. A batch job on the old image has already run for six hours
and would lose all of that work if restarted. Several other nodes run
long-lived services that may never leave those nodes on their own.

The team creates `workers-v2` with the new image and keeps `workers-v1`
on the old one. Setting the old pool's node limit to zero stops it from
scaling up. But when the batch job finishes this afternoon, the Kubernetes
scheduler can still place the next job on the node it just vacated.
Tainting each old node by hand leaves the team to decide when to move the
services and how to make sure enough capacity is available first.

Routine disruption policies give the team no reliable way to finish the
migration. The old nodes still match their template, the services keep
them busy, and the new nodes may cost more.

**The team wants to switch provisioning to the new image today and move
existing services during tonight's maintenance window.** Setting the old
NodePool's `spec.lifecycle` to `Retiring` stops Kaptain from using it for
new demand. The pool's `spec.disruptionRules` determine when Kaptain may
start removing nodes and how quickly it can proceed.

### Goals

- Direct new demand away from the old pool while existing jobs keep running.
- Apply the same maintenance window and disruption budget to empty and
  non-empty nodes. Continue evaluating other nodes when one is blocked.
- Confirm that the workloads have somewhere to run before draining a node.
- Let administrators pause migration while keeping the old pool closed to
  new provisioning.

### Non-goals

- Designate a single destination NodePool or rewrite workload selectors,
  affinity rules, or tolerations.
- Guarantee a completion deadline, force protected Pods off their nodes,
  or automatically delete the NodePool object.
- Change how Kaptain handles direct deletion or provider interruptions.

## Proposal

### User stories

#### Switch images while a batch job finishes

In the morning, an administrator verifies that nodes in `workers-v2`
register successfully and that a representative workload starts on them.
The administrator sets `workers-v1` to `Retiring` and schedules retirement
for the early hours of the next day.

The batch job keeps running. Only these two pools meet the job's
requirements, so Kaptain uses `workers-v2` if the next batch needs new
nodes. When the first job finishes in the afternoon, the retirement taint
keeps Pods without a matching toleration off the old node. The empty node
stays until the maintenance window opens. The administrator can arrange
both steps with a single change in the morning.

#### Move services one node at a time

The service team allows retirement from 01:00 to 03:00 UTC each day, with
at most one retirement starting in any ten-minute period. During candidate
evaluation, Kaptain skips a node if a PodDisruptionBudget (PDB) blocks
eviction of any service Pod on it. Kaptain can still evaluate other nodes
on subsequent scans.

If a job might run past 01:00, its owner can add
`kaptain.sh/do-not-disrupt: "Retiring"` to the Job's Pod template.
This [protection](do-not-disrupt.md) keeps Kaptain from retiring the node
until the job finishes or the owner lifts the protection.

#### Pause migration when replacement nodes fail to register

Moving a service requires another node. The new instance starts but never
registers, so the service keeps running on its original node. The
administrator traces the failure to a startup script that fails on one
instance type. Disabling the old pool's retirement rules while leaving it
in `Retiring` prevents further retirement attempts from launching more
replacements during the investigation.

If the team needs the old image to handle new traffic during the fix, the
administrator can return the old pool to `Active`. This does not recreate
nodes that have already been released.

#### Find out why the last node remains

After the maintenance window, one node remains in the old pool. A
Deployment's Pod template still specifies `kaptain.sh/nodepool: workers-v1`
in its `nodeSelector`. No node in the new pool can satisfy that selector,
regardless of how much CPU and memory it has.

The service owner updates the template to allow replicas to run in the new
pool. After the rollout, Kaptain can retire the remaining node when the
rules next allow it. The administrator verifies that the old pool has no
remaining NodeInstances or Nodes before removing it from the cluster
configuration.

### Risks and mitigations

| Risk | Mitigation |
| --- | --- |
| An existing `[All]` rule may allow retirement as soon as the lifecycle changes. | Set `lifecycle: Retiring` and `disruptionRules: []` together to stop provisioning while keeping existing nodes. |
| A new node becomes Ready but the service fails on the new image or network. | Test a representative workload first. Monitor service health during the migration and pause further retirements if needed. |
| Old and new nodes overlap, and replacements may keep incurring costs after cancellation. | Use existing capacity first. Check that pool limits and provider quotas allow replacements to launch while the old nodes still exist. |
| A workload pinned to the old pool leaves replacement Pods Pending. | Check node selectors, required affinity, and tolerations before the switch. Retirement preserves these constraints. |

## Design details

### How the lifecycle selects disruption reasons

The **source NodePool** owns the nodes being retired. A **destination
NodePool** provides capacity for their workloads. A migration can use
capacity from more than one destination NodePool.

The default lifecycle is `Active`. **Once a NodePool is `Retiring`, Kaptain
evaluates only the `Retiring` reason for voluntary disruption in that
NodePool.** If retirement is blocked, Kaptain never falls back to `Empty`,
`Cheaper`, or `Drifted`, even for an empty node.

The table assumes default settings elsewhere and available budget for any
matching rules.

| Lifecycle | Disruption rules | Can the NodePool scale up? | How Kaptain handles existing nodes |
| --- | --- | --- | --- |
| `Active` | Only `[Retiring]` | Yes | No voluntary disruption reason applies. |
| `Active` | `[All]` | Yes | Evaluate `Empty`, `Drifted`, and `Cheaper` under their usual conditions. |
| `Retiring` | `disruptionRules: []` | No | Keep all nodes. |
| `Retiring` | Only routine reasons, such as the default `[Empty]` or `[Cheaper, Drifted]` | No | Keep all nodes, including empty ones. |
| `Retiring` | A rule covering `Retiring`, including `[All]` | No | Evaluate both empty and non-empty nodes for retirement. |

### Two ways to retire a NodePool

These examples show only the fields to change on the source NodePool.
Keep its existing `templateRef`, constraints, and limits. The destination
NodePool stays `Active` and needs no retirement rule to accept workloads.

**Stop provisioning and keep existing nodes.** Use this configuration to
pause migration or while deciding on a maintenance window.

```yaml
spec:
  lifecycle: Retiring
  disruptionRules: []
```

**Stop provisioning now and migrate during a daily maintenance window.**
The following rule allows retirement from 01:00 to 03:00 UTC. The default
for `timeZone` is UTC.

```yaml
spec:
  lifecycle: Retiring
  disruptionRules:
    - reasons: [Retiring]
      nodeBudget: 1
      window: 10m
      schedule: "0 1 * * *"
      duration: 2h
      timeZone: UTC
```

### Maintenance windows and retirement budgets

The **maintenance window** (`schedule`, `duration`, `timeZone`) determines
when the rule applies. The **rolling window** (`window: 10m`) determines
which retirements count against `nodeBudget`. Before retiring another node,
Kaptain counts retirements that started in the last ten minutes and any
earlier retirements still in progress.

Each source node uses one budget slot, even if it is empty. If moving five
Pods off a node requires two replacement nodes, the retirement still uses
one slot. The replacements count against the destination NodePool's
`limits`. PDBs govern Pod evictions.

#### When can node B start retirement?

Suppose this is the only rule. At 01:05, Kaptain reserves a budget slot
for node A and records `startedAt` in the source NodePool's
`status.disruptions`. **With one slot, B must wait until A's retirement
is complete and ten minutes have passed since A started.** If Kaptain
cancels before deletion, it returns the slot immediately.

| Outcome for A | Earliest retirement start for B | Why |
| --- | --- | --- |
| A's retirement completes at 01:06. | 01:15 | A's start at 01:05 counts for ten minutes, even though retirement took only one minute. |
| A's retirement completes at 01:18. | 01:18 | The ten minutes elapsed at 01:15. Completion at 01:18 frees the slot without another ten-minute wait. |
| Kaptain cancels A's retirement and returns the slot at 01:08. | 01:08 | A stays in the pool. The cancelled operation no longer counts. |

With `nodeBudget: 2`, B could use the second budget slot as soon as A's
retirement completes at 01:06. Kaptain still retires one node at a time
within a NodePool. B must remain eligible at the next scan.

#### What happens at 03:00?

Suppose a node starts retirement at 02:58. If the maintenance window closes
while Kaptain is waiting for replacement capacity, Kaptain cancels retirement
on revalidation and keeps the source node. If Kaptain already requested
deletion, draining and release can continue past 03:00.

#### How do overlapping rules interact?

Kaptain uses **the smallest number of remaining budget slots** across all
active rules that cover `Retiring`. If any of them has no slots left, or
if none applies, Kaptain cannot start another retirement.

Now suppose the source NodePool also has an all-day `[All]` rule allowing
two disruptions per hour. While the NodePool was `Active`, Kaptain started
two empty-node removals at 00:20 and 00:40. Both finished before the
administrator switched the NodePool to `Retiring` at 01:05.

| Rule | Operations that count at 01:05 | Budget slots left |
| --- | --- | --- |
| `[Retiring]`, one node per ten minutes | No retirements have started. | 1 |
| `[All]`, two nodes per hour | Both `Empty` removals fall within the past hour. | 0 |

Retirement must wait until 01:20, when the first removal falls outside the
one-hour window. Changing the lifecycle preserves that shared history.

At 03:00 the scheduled rule stops applying, but the all-day `[All]` rule
can still allow retirement. **To restrict retirement to the maintenance
window**, replace `[All]` with `[Empty, Drifted, Cheaper]` in the all-day
rule and keep `[Retiring]` in the scheduled rule. `All` must appear alone
and cannot express exceptions.

### How Kaptain excludes the source NodePool from new demand

Kaptain checks the owning NodePool's `spec.lifecycle`. Even before taints
reach the Nodes, Kaptain excludes both ready and launching capacity in a
retiring NodePool when planning for pending Pods or moving workloads off
other nodes. Unreleased instances still count against the source
NodePool's `limits`.

The controller adds the `kaptain.sh/retiring:NoSchedule` taint to managed
nodes in the source NodePool. Existing Pods can keep running. The Kubernetes
scheduler may still bind a new Pod before the taint arrives or if the Pod
tolerates it. Kaptain excludes the node in either case.

### Which nodes can retire?

Kaptain simulates removing one source node at a time. It excludes the
source from placement and checks every Pod that needs to move. Retirement
does not require waiting for `consolidateAfter` or finding a cheaper
replacement. Node health, recent workload activity, eviction constraints,
and budgets still apply.

These examples assume an available budget slot. Each row shows a separate
decision in the same source NodePool.

| Node | Situation | Decision |
| --- | --- | --- |
| A | No workload needs to move and nothing blocks retirement. | Remove A after revalidation. It uses one budget slot. |
| B | All workloads fit on existing eligible nodes. | Remove B after revalidation without launching new nodes. |
| C | Existing nodes lack capacity, but an eligible `Active` NodePool can scale up. | Launch replacements, wait for readiness, and simulate again before removing C. |
| D | Only retiring NodePools have suitable capacity, and no other NodePool can scale up. | Keep D and reassess later. |
| E | During evaluation, a Pod is protected, cannot be evicted, or has no feasible placement. | Skip E before starting the drain. |

Kaptain uses existing capacity first. When it needs new nodes, it selects
only `Active` NodePools that are Ready. The simulation respects each Pod's
scheduling constraints. The Kubernetes scheduler makes the final binding
decision for each replacement Pod.

### From simulation to deletion

1. **Check eligibility.** Skip the node if the Node or any unfinished Pod
   bound to it blocks `Retiring` through `kaptain.sh/do-not-disrupt`.
   Protecting only `"Empty"` or `"Cheaper,Drifted"` still permits retirement.
   Workloads must also pass eviction checks, including PDBs.
2. **Simulate and reserve a budget slot.** If placement succeeds, record
   `reason: Retiring` in the source NodePool's `status.disruptions`. Mark the
   source node and add `kaptain.sh/disrupting:NoSchedule`. Launch any
   required replacements and wait for them to become ready.
3. **Revalidate before deletion.** Check the lifecycle, budget, protection,
   and eviction constraints again. Request deletion of the source
   NodeInstance only if another simulation confirms that no more capacity
   is needed. The existing termination process cordons the node, evicts
   Pods, waits for volumes to detach, and releases the instance.
4. **Cancel if conditions change.** If a replacement fails, the budget no
   longer permits retirement, or a final check fails before deletion,
   clear the disruption marker and taint and return the budget slot.
   Keep the retirement taint while the source NodePool is `Retiring`.
   Replacements already launched may remain in the cluster.

**PDBs also apply during the drain.** Kubernetes checks each eviction
against the current PDB. For example, if two replicas on the same node
share a PDB that allows one disruption, Kubernetes may evict the first
Pod and delay the second until a replacement replica becomes available.

### Tracking progress

A NodePool's `Ready=True` condition describes template readiness. To track
retirement, check the source NodePool's NodeInstances, Nodes, and workloads.

| Observation | What to check |
| --- | --- |
| Nodes have the retirement taint but none are leaving. | Check which rules are active. Compare their budgets with the reasons and start times in `status.disruptions` and any operations still in progress. |
| A few nodes remain. | Look for a `DisruptionBlocked` event on each Node identifying a protection annotation. Also check PDBs and Pod scheduling constraints. |
| A node marked `kaptain.sh/disruption-reason: Retiring` is still running. | Check replacement readiness and the source NodeInstance's `deletionTimestamp` to see whether deletion has started. |
| No NodeInstances or corresponding Nodes remain in the source NodePool. | The administrator can remove the NodePool. Completed operations may still appear in the rolling budget history. |

### Pausing migration and resuming provisioning

- **Pause migration.** Keep the source NodePool in `Retiring` and disable
  every rule that covers retirement. Provisioning stays disabled.
  Re-enable the rules when the issue is resolved.
- **Resume provisioning.** Set the source NodePool back to `Active`.
  Kaptain removes its retirement taint and preserves other taints. Restore
  any routine disruption rules you removed when configuring retirement.

Neither action can undo a deletion that has already started.

### Compatibility

NodePools that omit `spec.lifecycle` default to `Active` and keep their
existing provisioning and disruption behavior.

### Test plan

- **Lifecycle and rules.** Cover the default rules, an empty list, routine
  reasons only, `[Retiring]`, and `[All]`. Verify that even empty nodes
  cannot bypass a closed maintenance window or an exhausted budget.
  Check that a retirement still in progress counts after the rolling
  window expires and that overlapping rules use the smallest allowance.
- **Two NodePools in kind.** Verify that Kaptain excludes the source
  NodePool before its taints appear. Let a job finish and confirm that the
  empty node stays until the maintenance window opens. Exercise migration
  with spare capacity and with a required replacement.
- **Blocked workloads.** Pin a Pod to the source NodePool or block eviction
  during candidate evaluation with a PDB or protection annotation. Verify
  that other nodes can retire and the remaining node becomes eligible
  after the restriction is lifted.
- **Replacement failure and pause.** Keep a replacement from becoming
  ready. Close the maintenance window or pause migration before deletion.
  Confirm that the source node stays and the budget slot becomes available
  again when the rule applies. Return the source NodePool to `Active` and
  verify that only the retirement taint is removed.
