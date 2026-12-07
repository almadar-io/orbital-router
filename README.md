<div align="center">

# orbital-router

**The host-side router: instance registry, envelope routing and down detection.**

[![CI](https://github.com/almadar-io/orbital-router/actions/workflows/ci.yml/badge.svg)](https://github.com/almadar-io/orbital-router/actions/workflows/ci.yml) [![License: FSL-1.1-ALv2](https://img.shields.io/badge/license-FSL--1.1--ALv2-blue)](LICENSE)

</div>

<p align="center"><sub>Part of <a href="https://github.com/almadar-io/orb"><b>Orb</b></a>: a programming language of composable state machines. <a href="https://orb.almadar.io">orb.almadar.io</a></sub></p>

When several Almadar kernel instances run in one host, something has to carry an emit from one to another. `orbital-router` is that host side: the kernel decides what an emit is and judges inbound envelopes; this crate keeps the registry, posts each envelope to its receiver's kernel, where it is a message of that unit's program process (the kernel's mailbox orders it and bounds it), and tracks which instances are down. Transport stays behind the `Instance` trait.

## Where this fits

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/almadar-io/orb/main/static/img/readme/architecture/orbital-router-dark.svg">
  <img src="https://raw.githubusercontent.com/almadar-io/orb/main/static/img/readme/architecture/orbital-router-light.svg" width="100%" alt="Where orbital-router sits in the Almadar architecture">
</picture>

| Upstream (this repo depends on) | Downstream (depends on this repo) |
|---|---|
| [orbital-core](https://github.com/almadar-io/orbital-core): envelopes and the kernel (`orbital-core-base`, `orbital-core-runtime`) | None among the Orbital crates yet: hosts embed it |

## Quick start

```bash
npm install --no-save --no-package-lock @almadar/core @almadar/std @almadar/lolo-ar @almadar/lolo-sl
cargo test
```

## What's inside

| Item | Role |
|---|---|
| `Router` | The registry and delivery: `register`, `unregister`, `register_supervisor`, `route`, `mark_down`, `mark_up`, `is_down`, `down_log`, `lost` |
| `Instance`, `KernelInstance`, `VerdictTo` | The seam a transport implements (`post_envelope`, the receiver's verdict back through `VerdictTo`); `KernelInstance` wraps an in-process `RuntimeKernel`, served on the calling thread when no host serves it |
| `DownReason`, `DownRecord`, `Lost`, `RouterError` | Why an instance is down (`Crashed`, `Killed`, `Unreachable`, `Exited`), the record kept of it, and envelopes that could not be delivered or answered |
| `ROUTER_INSTANCE`, `INSTANCE_DOWN` | The router's own sender name (`"router"`) and the event it sends when a receiver is down |

The code is in `src/router.rs` and `src/instance.rs`; tests are in `tests/router.rs`.

## Development

The crate reads the Almadar language data (patterns, operators, themes, vocabularies) from installed npm packages, so install those first (this is the CI recipe; the toolchain is pinned to Rust 1.93.0 in `rust-toolchain.toml`):

```bash
npm install --no-save --no-package-lock @almadar/core @almadar/std @almadar/lolo-ar @almadar/lolo-sl
cargo test
```

Its `orbital-*` dependencies are git dependencies on the `main` branch of their own repos.

Open gaps are tracked in [Almadar_Gaps.md](Almadar_Gaps.md). Work on `main`; never create a feature branch. Inside the monorepo this repo is the submodule `orbital-rust/crates/orbital-router`; work from `orbital-rust` with `cargo test -p orbital-router`.

## Docs

- [Orb documentation](https://orb.almadar.io/docs): the language, the `orb` CLI and how the pieces fit

## License

[Functional Source License 1.1, Apache 2.0 future license](LICENSE) (FSL-1.1-ALv2): free for any use except a competing product or service; each release becomes Apache 2.0 two years after it ships.
