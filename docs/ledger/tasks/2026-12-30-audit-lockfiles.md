---
status: in-progress
---

# Update the lockfiles the scheduled `cargo audit` fails on

## Objective

The daily `cargo audit` on `main` (54877f5) has failed since 2026-12-03 (issue
#51). The lockfiles are outdated, not the workflow. Move only the crates it
reports, only in the lockfiles it reports; no new ignores, no change to
`audit.yml` or any `Cargo.toml`.

## Acceptance criteria

- [x] The audit loop from `audit.yml` passes on all 7 lockfiles.
- [x] Only targeted `cargo update -p <crate>`; every other change explained.
- [x] Four gates green; the four changed examples build with `--locked`.
- [ ] Merged; the scheduled audit passes on `main` and closes #51.

## Verification

| Check | Command | Result |
|---|---|---|
| Before | the `audit.yml` loop at 54877f5 | 5 of 7 lockfiles fail: `serde_json` advisories (workspace, `benchtool`, `embedded`); yanked `pin-project-lite` 0.2.17 (workspace, `producer`, `postgres/dbtool`) and `serde`, `serde_core`, `serde_derive` 1.0.229 (the four examples) |
| Workspace | `cargo update -p serde_json -p pin-project-lite` | serde_json 1.0.149→1.0.157, pin-project-lite 0.2.17→0.2.19 |
| `benchmark/benchtool`, `embedded` | `cargo update -p serde_json -p serde -p serde_core -p serde_derive` | serde_json 1.0.154→1.0.157 and 1.0.151→1.0.157; serde, serde_core, serde_derive 1.0.229→1.0.230 |
| `grpc-producer/producer`, `postgres/dbtool` | `cargo update -p pin-project-lite -p serde -p serde_core -p serde_derive` | pin-project-lite 0.2.17→0.2.19; serde, serde_core, serde_derive 1.0.229→1.0.230 |
| Other changes | `git diff` | one: `serde_json` in the workspace lockfile now lists `foldhash`, the hasher of its `preserve_order` feature. `foldhash` 0.2.0 was already locked; no package added or removed |
| After | the `audit.yml` loop | passes on all 7 lockfiles |
| Gates | `cargo fmt --check`; `cargo clippy --workspace --all-targets -- -D warnings`; `cargo test --workspace` | clean; clean; 702 passed, 0 failed (Windows; no backend URLs set, so the suites that need a server skip) |
| Examples | `cargo build --locked` for the four changed examples | all build |

## Outcome

Lockfile updates only. Open: merge, and the next scheduled run on `main`.
