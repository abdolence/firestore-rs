# Quick start

Cargo.toml:

```toml
[dependencies]
firestore = "0.72"
```

Pipelines and SQL need a database of the Enterprise edition, see
[Standard and Enterprise editions](./editions.md).

## Crypto provider error

Depends on your other dependencies you may see the error like:

```text
no process-level CryptoProvider available -- call CryptoProvider::install_default() before this point
```

The default features bring the aws-lc-rs provider of rustls. The error means that `auth-default-crypto` is off,
or that another dependency brings a second provider and rustls doesn't choose between them.
Add rustls to your dependencies:

```toml
[dependencies]
rustls = "0.23"
```

And install the provider before creating a Firestore client:

```rust,ignore
rustls::crypto::aws_lc_rs::default_provider().install_default().expect("Failed to install rustls crypto provider");
```

## Running the examples

All examples available in the [examples](https://github.com/abdolence/firestore-rs/tree/master/examples) directory.

To run an example with environment variables:

```bash
PROJECT_ID=<your-google-project-id> cargo run --example crud
```
