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

TODO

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

TODO

## Error handling and logging

TODO

## Testing

TODO
