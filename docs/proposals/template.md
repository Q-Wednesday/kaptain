---
title: "Proposal title"
authors:
  - "@github-handle"
creation-date: YYYY-MM-DD
---

# Proposal title

<!--
Copy this file to docs/proposals/<short-descriptive-name>.md. Match the
title above to the heading. Replace the prompts and sample rows and remove
the comments. Keep Compatibility and Test plan even for internal changes.
-->

## Background and motivation

Describe a concrete situation where the current behavior causes a problem.
Explain what users can do today, why that falls short, and who is affected.
Introduce the proposed change and the outcome users should expect.

### Goals

- Describe an outcome that a user or operator can verify.

### Non-goals

- Name a related behavior that will stay unchanged or a use case outside
  the scope of this proposal.

## Proposal

### User stories

<!--
Give each scenario its own heading. For an internal change with no
user-facing behavior, you can omit this section.
-->

#### What the user wants to accomplish

Describe the situation, the action the user takes, and the result they
expect. Include a short example if it clarifies the outcome.

### Risks and mitigations

| Risk | Mitigation |
| --- | --- |
| Describe a concrete failure and its impact on users. | Explain how to prevent, detect, or limit the impact. |

## Design details

Explain how the change works. Organize the discussion around the decisions
that reviewers need to understand. Add descriptive subheadings as needed.

<!--
Choose topics that fit the change. For example:
- For a scheduling algorithm, walk through candidate selection, scoring,
  and tie-breaking with a small example.
- For a cache, explain how entries are populated and invalidated and what
  happens when a controller reads stale data.
- For an API change, show a minimal example and explain defaults,
  validation, and interactions with existing policies.
-->

### Compatibility

Explain what changes for existing users and workloads after an upgrade.
Consider behavior with unchanged configuration, resource usage, APIs,
CRDs, permissions, and stored data. List any required upgrade steps.

### Test plan

Describe how to verify the goals and what should stay unchanged. Choose
checks that fit the change, such as unit tests, end-to-end scenarios, or
benchmarks. State the expected outcome for each check.

<!--
Draft review (remove before submitting)
- Scope: For a small change, one user story and one example may suffice.
  Omit the tables if a sentence explains the behavior clearly.
- Architecture: Identify concrete failure modes and unnecessary mechanisms.
  Would a smaller change satisfy the goals? Explain the trade-off.
- Product: Check each user story against the proposed behavior. Flag
  surprising defaults or effects on existing users, data, and APIs.
- Resolve findings in the relevant sections. Keep results out of the test plan.
-->
