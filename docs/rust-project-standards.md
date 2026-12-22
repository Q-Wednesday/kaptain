# Kaptain Rust Project Standards

## Rust style and naming

### Formatting

All Rust code must be formatted with `rustfmt` and pass Clippy without warnings.

### Imports

Imports should appear in the following order, with a blank line between groups.

1. Standard library
2. External crates
3. Local modules

Production code should use explicit imports. Test modules may use `use super::*`.

### Naming conventions

- Cargo packages use `kebab-case`, as in `kaptain-api`. The corresponding
  crate name in Rust is `kaptain_api`.
- Modules, files, functions, and variables use `snake_case`.
- Types, traits, and enum variants use `UpperCamelCase`.
- Constants and statics use `SCREAMING_SNAKE_CASE`.

Type names retain established cloud provider acronyms in uppercase, as in
`AWSProvider` and `AWSNodeTemplate`. Names should include units when the type
alone leaves them unclear, as in `memory_mib` and `elapsed_ms`.

### Control flow

Functions should use early returns or `let ... else` when doing so reduces
nesting and makes the main execution path easier to follow.

## Module layout

- Use `name.rs` for a module and `name/` for its children. For example,
  [provisioning.rs](../kaptain/src/controllers/provisioning.rs) coordinates
  a batch and [provisioning/capacity.rs](../kaptain/src/controllers/provisioning/capacity.rs)
  accounts for available capacity.
- Keep helpers and constants in the module that owns them. Move shared
  definitions to the nearest common parent when a second caller needs them.
- Keep implementation details private. Expose only the entry points a caller
  needs, using `pub(super)` or `pub(crate)` for internal interfaces.

## Component boundaries

### Cloud providers

Keep cloud SDK calls and resource discovery in provider-specific code.
Reuse the shared NodePool, provisioning, and NodeInstance controllers across providers.

- Implement [`NodeTemplate`](../kaptain/src/controllers/node_template.rs) on
  the provider's template CR to expose its status conditions.
- Implement [`InstanceCatalog`](../kaptain/src/controllers/instance_type.rs)
  on the provider. Set `InstanceCatalog::Template` to that CR type and resolve
  each template into shared [`InstanceType`](../kaptain/src/model/instance_type.rs)
  candidates.
- Implement [`InstanceProvider`](../kaptain/src/providers/instance.rs) for
  instance creation, lookup, and termination. Keep provider IDs and SDK
  request details in the provider. The NodeInstance controller owns retries,
  registration, draining, and finalization.

Keep pool eligibility, limits, and DaemonSet overhead in the shared
`CandidateResolver` so each provider uses the same scheduling rules.

## Kubernetes APIs

- Define each resource, its spec, status, and resource-specific types in one
  [versioned module](../crates/kaptain-api/src/v1alpha1). Re-export the resource
  and spec from [v1alpha1.rs](../crates/kaptain-api/src/v1alpha1.rs).
  Keep shared types such as `ResourceRef` in `common.rs`.
- Derive `CustomResource` and `KubeSchema` on the spec. Declare validation
  in Rust and [regenerate the CRDs](development.md#crd-manifests). Use
  `camelCase` on the wire and explicit renames for Kubernetes spellings
  such as [`providerID`](../crates/kaptain-api/src/v1alpha1/node_instance.rs).
- Update conditions by type with the [condition helpers](../kaptain/src/controllers/conditions.rs).
  Set `observedGeneration` to the generation evaluated. Preserve
  `lastTransitionTime` when only the reason, message, or generation changes.
  Skip status writes when nothing changed.

## Error handling and logging

- Use `thiserror` for errors callers need to distinguish. Add context at the
  failing operation and preserve the source with `#[source]` or `#[from]`,
  as in [ConfigError](../kaptain/src/config.rs).
- Log with `tracing` at the point that decides how to handle a failure. Use
  structured fields for resource names and errors. Avoid logging the same
  error at every layer or including credentials and raw request bodies.

## Testing

- Put unit tests in a separate file such as [config/tests.rs](../kaptain/src/config/tests.rs)
  and declare `#[cfg(test)] mod tests;` in the owning module. Use a package's
  `tests/` directory for tests of its public interface.
- Test observable behavior and regressions. For a controller, useful cases
  include recovery after a failed lookup and an unchanged status on retry.
  Check error codes and causes without matching full SDK messages.
- Cover public schema guarantees in [api_schema.rs](../crates/kaptain-api/tests/api_schema.rs).
  Avoid repeating those assertions in controller tests. Keep tests that need
  live credentials [opt-in](development.md#checks-and-tests).
