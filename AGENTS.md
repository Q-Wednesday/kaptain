# Kaptain coding agent guide

## Repository map

- [app.rs](kaptain/src/app.rs) initializes the process. [controllers.rs](kaptain/src/controllers.rs)
  registers resource controllers with the [runtime](kaptain/src/runtime).
- [Controllers](kaptain/src/controllers) reconcile Kubernetes resources.
  [Scheduling](kaptain/src/scheduling) evaluates placement against the
  [shared model](kaptain/src/model).
- [Providers](kaptain/src/providers) implement cloud operations.
- [kaptain-api](crates/kaptain-api/src) owns the Rust API types and CRD generator.

## Working on a change

- Follow the [Rust project standards](docs/rust-project-standards.md). Check
  the owning module and its tests before adding an abstraction.
- For API changes, [regenerate the CRDs](docs/development.md#crd-manifests)
  from the Rust types. Include both in the diff and update affected
  [samples](config/samples).
- Run the smallest relevant [developer checks](docs/development.md#checks-and-tests)
  from the workspace root. Confirm a filtered test actually ran. For docs,
  verify affected links, commands, and examples.
- Follow [CONTRIBUTING.md](CONTRIBUTING.md) for PR scope, English titles,
  and signed commits. Use the [PR template](.github/PULL_REQUEST_TEMPLATE.md)
  when creating or updating a PR. Report what ran and explain skipped checks.
