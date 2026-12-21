# Developer guide

This guide covers building Kaptain, running checks, and updating generated
manifests. Run all commands from the repository root. For the contribution
process and commit requirements, see [CONTRIBUTING.md](../CONTRIBUTING.md).

## Prerequisites

- Git.
- Rust 1.100.1 or newer, installed with [rustup](https://rustup.rs/).
- A native C compiler and linker. On Ubuntu and Debian, install `build-essential`.

[rust-toolchain.toml](../rust-toolchain.toml) selects the stable toolchain with
rustfmt and Clippy. The workspace [Cargo.toml](../Cargo.toml) declares the minimum
Rust version, and [presubmit](../.github/workflows/presubmit.yml) pins its CI
toolchain. Update the workspace baseline and CI toolchain together when changing
the supported compiler version.

The current API schema tests and CRD generator run without a Kubernetes cluster
or cloud credentials.

## Build and run

The root [Cargo.toml](../Cargo.toml) defines the workspace. The main application
package lives in [kaptain/](../kaptain), with its own
[Cargo.toml](../kaptain/Cargo.toml).

```sh
cargo build --locked --jobs 1 -p kaptain
cargo run --locked --jobs 1 -p kaptain
```

## Local development with Cloudemu

Use an existing Kind cluster with Docker, kubectl and RKO installed. Both
scripts use the current kubectl context. Set `KIND_CLUSTER_NAME` (default
`kind`) to the same cluster's Kind name for image loading.

Run `./kaptain-dev/dev.sh up` once from the
[Cloudemu repository](https://github.com/kaptain-sh/cloudemu/tree/development/kaptain-dev#start-cloudemu-once).
If the prebuilt image is inaccessible or Kind cannot load the multi-platform
image, follow Cloudemu's local build instructions.

From Kaptain, run the commands below. For a custom cluster, first change the
sample's discovery tags to your cluster name and its role to `<name>-node`.

```sh
./hack/local-kind-dev.sh up
kubectl apply -f config/samples/awsnodetemplate.yaml
kubectl get awsnodetemplate aws-default -o yaml
```

Check the `SubnetsReady` and `SecurityGroupsReady` conditions. Repeat
`./hack/local-kind-dev.sh up` after Kaptain code changes.

`./hack/local-kind-dev.sh down` removes Kaptain and keeps the shared namespace,
CRDs and Cloudemu resources. Run `./kaptain-dev/dev.sh down` in Cloudemu
when you have finished with the lab.

## Formatting and linting

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked --jobs 1 -- -D warnings
```

Run `cargo fmt --all` to apply formatting changes. Clippy warnings fail the
presubmit check.

## Tests

Use the smallest test scope that covers the change. For API definitions and
validation rules, run the schema tests:

```sh
cargo test --locked --jobs 1 -p kaptain-api --test api_schema -- --test-threads=1
```

To select one test, add its name before `--`. Confirm that the filter actually
runs tests; a successful run with zero tests does not validate the change.

For broader changes, run the complete Rust test suite:

```sh
cargo test --workspace --locked --jobs 1 -- --test-threads=1
```

## CRD manifests

Rust API definitions in [kaptain-api](../crates/kaptain-api/src/v1alpha1) generate
the manifests in [config/crd](../config/crd). The generator and consistency
checks live in [crdgen.rs](../crates/kaptain-api/src/bin/crdgen.rs). After
changing an API definition, regenerate the manifests and check that the
committed files match:

```sh
cargo run --locked --jobs 1 --bin crdgen
cargo run --locked --jobs 1 --bin crdgen -- --check
```

Use `--output-dir PATH` to write manifests to another directory. Commit generated
YAML with the corresponding Rust definitions, and update affected
[examples](../config/samples). Do not edit generated manifests by hand.

## Documentation

Build the Rust API documentation with:

```sh
cargo doc --workspace --no-deps --locked --jobs 1
```

## Presubmit

The [presubmit workflow](../.github/workflows/presubmit.yml) runs formatting,
Clippy, tests, CRD generation and consistency checks, documentation, and a CLI
smoke check. Its workflow file is the reference for the complete set of commands.

The examples above limit build and test concurrency. On shared hosts, check
available resources before resource-intensive validation and use container or
cgroup limits for the whole job; worker counts alone do not bound memory use.
