# Contributing to Cacheman

Thanks for helping improve Cacheman.

## Before opening an issue

Include:
- Cacheman commit or version
- OS and Rust toolchain (`rustc --version`, `cargo --version`)
- Exact commands or a minimal reproducer
- Expected and actual results
- Logs with credentials and private data removed

## Development workflow

```bash
cargo fmt --check
cargo clippy --all-targets --all-features
cargo test
```

For code changes:
1. Keep protocol, storage, and server responsibilities separated.
2. Add tests for normal behavior, invalid input, and boundary cases.
3. Avoid claiming Redis compatibility unless verified against Redis behavior.
4. Document persistence and replication guarantees precisely.
5. Include benchmark methodology for performance claims.

## Pull requests

Use focused pull requests with a clear motivation, implementation summary, test evidence, and any compatibility impact. Do not include secrets, generated AOF data, private keys, or machine-specific build artifacts.
