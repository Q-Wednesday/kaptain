# Kaptain Rust standards

## Style and naming

- Format with `rustfmt` and keep Clippy warning-free.
- Group imports by standard library, external crates, then local modules.
  Leave a blank line between groups. Use explicit imports in production
  code. Tests may use `use super::*`.
- Use `kebab-case` for Cargo packages (`kaptain-api`) and `snake_case` for
  crate names (`kaptain_api`), modules, files, functions, and variables.
- Use `UpperCamelCase` for types, traits, and enum variants. Preserve cloud
  acronyms such as `AWS` in `AWSProvider`. Use `SCREAMING_SNAKE_CASE` for constants
  and statics.
- Prefer named constants over inline string literals for fixed values that
  carry domain meaning, define an external contract, or must stay consistent
  across call sites. Define them in the owning module. Examples include
  protocol methods, label and annotation keys, and configuration defaults.
- Include units when the type leaves them unclear, as in `memory_mib` or `elapsed_ms`.
- Prefer early returns or `let ... else` when they reduce nesting.

## Module layout

- Put a module in `name.rs` and its children in `name/`.
- Declare `#[cfg(test)] mod tests;` in the owning module and place unit tests
  in a separate file, as in [config/tests.rs](../kaptain/src/config/tests.rs).
  Put integration tests in the package's `tests/` directory.
- Keep helpers and constants private to their owner. When modules share them,
  use the nearest common parent and the narrowest visibility that works
  (`pub(super)` or `pub(crate)`).

## Cloud providers

Keep SDK calls, resource discovery, and provider ID handling in the provider.
Reuse the NodePool, provisioning, and NodeInstance controllers across clouds.

| Trait | Implement on | Responsibility |
| --- | --- | --- |
| [`NodeTemplate`](../kaptain/src/controllers/node_template.rs) | Template CR | Expose status conditions. |
| [`InstanceCatalog`](../kaptain/src/controllers/instance_type.rs) | Provider | Set `Template` to the template CR type and resolve it into [`InstanceType`](../kaptain/src/model/instance_type.rs) candidates. |
| [`InstanceProvider`](../kaptain/src/providers/instance.rs) | Provider | Plan, create, look up, and terminate instances. |
| [`DriftProvider`](../kaptain/src/providers/drift.rs) | Provider | Identify machine labels and check running instances against the current template. |

`CandidateResolver` handles pool eligibility, limits, and DaemonSet overhead.
The NodeInstance controller owns retries, registration, draining, and finalization.

## Kubernetes APIs and status

- Keep each resource, its spec, status, and supporting types in one module.
  Re-export the resource and spec from the version module under
  [`core`](../crates/kaptain-api/src/core/v1alpha1.rs) or the relevant provider,
  such as [`aws`](../crates/kaptain-api/src/aws/v1alpha1.rs).
  Providers may use [shared types](../crates/kaptain-api/src/core/v1alpha1/common.rs).
  Keep `core` independent of provider types.
- Derive `CustomResource` and `KubeSchema` on the spec. Define validation in Rust.
  Serialize fields as `camelCase` with explicit renames for Kubernetes spellings
  such as [`providerID`](../crates/kaptain-api/src/core/v1alpha1/node_instance.rs).
- Use the [condition helpers](../kaptain/src/controllers/conditions.rs) to
  update each condition by type. Set `observedGeneration` to the generation
  evaluated. Change `lastTransitionTime` only when the condition's status
  changes. Skip writes when the resource status is unchanged.

## Errors and logging

- Use `thiserror` when callers need to distinguish failures. Add operation
  context and preserve the cause with `#[source]` or `#[from]`, as in
  [`ConfigError`](../kaptain/src/config.rs).
- Log failures once where they are handled. Use structured `tracing` fields
  for resource names and errors. Omit credentials and raw request bodies.

## Testing

- Test observable behavior and regressions. Useful controller cases include
  recovery after a failed lookup and stable status on retry.
- Check error codes and causes without matching full SDK messages.
- Test schema guarantees once in [api_schema.rs](../crates/kaptain-api/tests/api_schema.rs).
  Keep [tests requiring credentials](development.md#checks-and-tests) opt-in.
