# kaptain

A next-generation Kubernetes node autoscaler and Karpenter alternative.

## Status

Early development. Rust definitions and generated CRDs cover NodePool,
AWSCommitment, and AWSNodeTemplate. The AWSNodeTemplate controller resolves
subnets and security groups. The NodePool controller reports whether
`spec.templateRef` points to an existing AWSNodeTemplate that is not being
deleted. Check `TemplateRefResolved` in `kubectl get np -o yaml`. A resolved
template can still have `Ready=False` or `Ready=Unknown`. Kaptain rechecks
resolved references every five minutes and retries missing or deleting
templates and lookup failures every 30 seconds. Both controllers share one
template watch and cache. Changes enqueue the pools that reference that template.
If the watch fails, NodePools report `TemplateRefResolved=Unknown` until the
watch recovers or a new list completes. After a relist, Kaptain rechecks
references even when the new list is empty.

## Getting started

Install Rust with [rustup](https://rustup.rs/). The current baseline is Rust
1.100.1 with edition 2024. Local development uses the stable toolchain; CI is
pinned to 1.100.1.

```sh
cargo run --locked --jobs 1 -p kaptain -- --version
```

Expected output:

```text
kaptain 0.1.0
```

Start the controllers with an AWS profile and a kubeconfig, or with the
corresponding in-cluster identities:

```sh
cargo run --locked --jobs 1 -p kaptain -- --config config/samples/kaptain-config.yaml
```

The configuration selects `cloudProvider: aws`. AWS credentials and region use
the SDK's standard configuration chain, including shared profiles, IRSA, and
EKS Pod Identity. The NodePool controller needs permission to list and watch
`nodepools` and `awsnodetemplates`, and to update `nodepools/status`.

## Development

```sh
cargo fmt --all -- --check
cargo check --locked --jobs 1 -p kaptain
```

See the [development guide](docs/development.md) for validation and resource
limits, and the [contribution guide](CONTRIBUTING.md) for signed commits.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
