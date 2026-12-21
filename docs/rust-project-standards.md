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

TODO

## Kubernetes APIs

TODO

## Error handling and logging

TODO

## Testing

TODO
