# ADR 0015 — Single-owner non-root deployment

> M11 changes HTTP access and deployment isolation under [ADR 0022](0022-m11-rest-access.md). Earlier releases retain this decision.

Status: Accepted (implementation of prescribed M8 scope)
Date: 2026-12-23

## Context

The MVP requires a multi-stage Docker build, Compose, Linux/local filesystem
storage, configuration examples, health checks and graceful shutdown. Existing
formats, APIs, identity, single-owner recovery and durability semantics are fixed.

## Decision

Build market-data-server in release with Cargo.lock and Rust 1.99.1 in the
official Rust Bookworm image. Pin both Rust and Debian runtime manifest digests;
review updates explicitly. Copy the executable and production configuration into
a separate runtime stage, retaining curl for bounded readiness checks. Build
context uses an allowlist excluding user data, credentials and generated outputs.

Use fixed UID/GID 10001, an exec-form PID 1 and SIGTERM. Compose mounts a named
data volume and read-only production configuration, binds the published port to
localhost and requires an environment API token. Drop capabilities, prevent new
privileges, keep the root filesystem read-only, and show finite RAM/CPU/PID/FD/log
limits. A fresh named volume inherits prepared directory ownership; existing
volumes/bind paths require operator-managed ownership, without privileged chown
entrypoints. Do not share one store between replicas.

Provide distinct development and production partial TOMLs inheriting validated
bounded defaults. Development keeps historical fixtures by disabling retention;
production explicitly enables 30-day retention and synchronized flush/seal. These
are selectable examples, not changes to built-in defaults or API acknowledgments.
Document retention deletion, loss of unflushed data, finite stop grace, TLS at an
external proxy, stopped-root backup and preservation of volumes during replacement.

CI builds the image and runs a disposable unique-project Compose smoke checking
non-root/read-only execution, health/authentication/exact values, SIGTERM exit zero
and metadata/flushed/tail rows after container replacement on the same volume.
Unit tests of configuration examples remain inline in the source file. Coverage
is measured independently from Docker smoke and performance runs.

## Consequences

Deployment is one container with local persistent state, not high availability,
replication or a backup service. Docker Desktop runs a Linux VM and does not prove
native-Linux filesystem/power-loss behavior. A named volume survives normal
replacement/down but is deleted by down --volumes. Stop grace can expire under
slow I/O and cgroups can OOM-kill; buffered acceptance is still non-durable.

APT resolution remains build-time and is not a fully reproducible package snapshot.
Only the locally built Linux architecture is claimed as executed; CI execution is
reported separately from local checks. The protocol, file layout, committed_rows,
CURRENT/recovery, identity/scales and REST contracts remain unchanged.
