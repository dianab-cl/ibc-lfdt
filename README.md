<!-- SPDX-License-Identifier: Apache-2.0 -->

# Inter-Blockchain Communication Protocol (IBC)

[![CodeQL](https://github.com/lfdt-ibc/ibc/actions/workflows/codeql.yml/badge.svg)](https://github.com/lfdt-ibc/ibc/actions/workflows/codeql.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/lfdt-ibc/ibc/badge)](https://scorecard.dev/viewer/?uri=github.com/lfdt-ibc/ibc)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://github.com/lfdt-ibc/ibc/blob/main/LICENSE)
[![Discord](https://img.shields.io/badge/Discord-5865F2?logo=discord&logoColor=white)](https://discord.gg/GRyJTnZuC2)
[![Version](https://img.shields.io/github/v/tag/lfdt-ibc/ibc?filter=cli/v*&label=version)](https://github.com/lfdt-ibc/ibc/releases)
[![codecov](https://codecov.io/gh/lfdt-ibc/ibc/graph/badge.svg)](https://codecov.io/gh/lfdt-ibc/ibc)

![banner](./.github/assets/cosmos-ibc-github.jpg)

IBC is an open standard for secure communication between independent networks. It lets networks, ledgers, and institutions exchange data and assets directly, without a third-party intermediary in between.

It is open source and developed in the open as an [LF Decentralized Trust](https://www.lfdecentralizedtrust.org/projects/ibc) project. Full documentation is published at [ibcprotocol.dev/docs](https://ibcprotocol.dev/docs).

## Synopsis

This repository is the canonical home of the inter-blockchain communication protocol (IBC): the specifications that define it, and the implementations that run it.

It consolidates design rationale, protocol semantics, and encoding descriptions for IBC, including both the core transport, authentication, & ordering layer (IBC/TAO) and the application layers describing packet encoding & processing semantics (IBC/APP), alongside the software that deploys IBC onto a chain and relays packets across it.

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for contribution guidelines.

## Repository layout

| Path | What it is                                                                                                  |
| ---- |-------------------------------------------------------------------------------------------------------------|
| [`spec/`](spec/) | The Interchain Standards: the specifications for the protocol itself.                                       |
| [`cli/`](cli/README.md) | IBC CLI: deploys IBC onto a chain, and runs the relayer and attestor processes that carry packets across it. |
| [`docs/`](docs/README.md) | How IBC works, the contracts, and the CLI: tutorials and reference.                                         |
| [`e2e/`](e2e/README.md) | Repository-wide black-box acceptance tests.                                                                 |
| [`proto/`](proto/) | Canonical protobuf source files used across the services and implementations.                               |
| [`gen/`](gen/README.md) | Committed code generated from canonical schemas and contract artifacts.                                     |
| [`examples/`](examples/besu-to-besu/README.md) | Runnable local chain setups to develop against.                                                             |
| [`scripts/`](scripts/) | Repository-level scripts.                                                                         |

## Documentation

The documentation is published at [ibcprotocol.dev/docs](https://ibcprotocol.dev/docs); the sources live in [`docs/`](docs/README.md).

- [What is IBC](https://ibcprotocol.dev/docs/ibc/01-introduction/01-what-is-ibc) is a high level overview of what IBC does and what it is for.
- [How IBC works](https://ibcprotocol.dev/docs/ibc/02-how-ibc-works/01-overview) covers the components that carry one packet between two chains.
- [IBC CLI](https://ibcprotocol.dev/docs/ibc/05-ibc-cli/01-overview) covers deploying IBC and running the processes that operate it.

IBC joined LF Decentralized Trust in November 2026. The announcement, [Advancing open interoperability through IBC’s contribution to LF Decentralized Trust](https://www.lfdecentralizedtrust.org/blog/advancing-open-interoperability-through-ibcs-contribution-to-lf-decentralized-trust), covers what that means for the project and how the protocol works.

## Community

- [IBC on the LFDT Discord](https://discord.gg/GRyJTnZuC2) — general questions, interoperability requirements, and development discussion happen in `#ibc-general`, which this link opens directly. It is the best place to reach maintainers.
- Community calls are monthly and open to anyone; maintainers hold issue triage every two weeks. Times and joining links are posted in the Discord.
- [CONTRIBUTING.md](CONTRIBUTING.md) covers how to create issues, propose changes, and the process for contributing. Read this page fully before opening an issue or PR. [GOVERNANCE.md](GOVERNANCE.md) and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) cover how decisions are made and what is expected of participants.
- Visit the [Get involved](https://ibcprotocol.dev/get-involved) page for more info.

## Releases

See [`RELEASES.md`](RELEASES.md) for versioning, supported release lines, and release signing.

## Interchain Standards

All standards at or past the "Draft" stage are listed here in order of their ICS numbers, sorted by category.

### IBC v2 Specifications

IBC v2 is the latest iteration of the IBC protocol. It streamlines the integration of IBC by removing the connection and channel handshake layers in favor of direct client-to-client packet flow. For an overview, see the [IBC v2](spec/IBC_V2/README.md) introduction.

#### Core Transport

| Interchain Standard Number | Standard Title | Stage | Implementations | Maintainer |
| -------------------------- | -------------- | ----- | --------------- | ---------- |
| [2](spec/IBC_V2/core/ics-002-client-semantics/README.md) | Client Semantics | Draft | [ibc-go](https://github.com/lfdt-ibc/ibc-go) | Protocol team |
| [4](spec/IBC_V2/core/ics-004-packet-semantics/PACKET_HANDLER.md) | Packet Semantics | Draft | [ibc-go](https://github.com/lfdt-ibc/ibc-go) | Protocol team |
| [5](spec/IBC_V2/core/ics-005-port-allocation/README.md) | Port Allocation | Draft | [ibc-go](https://github.com/lfdt-ibc/ibc-go) | Protocol team |
| [24](spec/IBC_V2/core/ics-024-host-requirements/README.md) | Host Requirements | Draft | [ibc-go](https://github.com/lfdt-ibc/ibc-go) | Protocol team |
| [26](spec/IBC_V2/core/ics-026-application-callbacks/README.md) | IBC Application Callbacks | Draft | [ibc-go](https://github.com/lfdt-ibc/ibc-go) | Protocol team |

#### App

| Interchain Standard Number | Version | Standard Title | Stage | Implementations | Maintainer |
| -------------------------- | ------- | -------------- | ----- | --------------- | ---------- |
| [27](spec/IBC_V2/app/ics-027-gmp/README.md) | v2 | General Message Passing | Draft | [ibc-go](https://github.com/lfdt-ibc/ibc-go) | Protocol team |

### IBC v1 Specifications

IBC v1 is the original version of the protocol. It establishes cross-chain communication through connection and channel handshakes before applications can exchange packets.

#### Meta

| Interchain Standard Number               | Standard Title             | Stage | Maintainer    |
| ---------------------------------------- | -------------------------- | ----- | ------------- |
| [1](spec/ics-001-ics-standard/README.md) | ICS Specification Standard | N/A   | Protocol team |

#### Core Transport

| Interchain Standard Number                                    | Standard Title             | Stage     | Implementations | Maintainer    |
| ------------------------------------------------------------- | -------------------------- | --------- | --------------- | ------------- |
| [2](spec/core/ics-002-client-semantics/README.md)             | Client Semantics           | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go), [ibc-rs](https://github.com/cosmos/ibc-rs) | Protocol team |
| [3](spec/core/ics-003-connection-semantics/README.md)         | Connection Semantics       | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go), [ibc-rs](https://github.com/cosmos/ibc-rs) | Protocol team |
| [4](spec/core/ics-004-channel-and-packet-semantics/README.md) | Channel & Packet Semantics | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go), [ibc-rs](https://github.com/cosmos/ibc-rs) | Protocol team |
| [5](spec/core/ics-005-port-allocation/README.md)              | Port Allocation            | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go) | Protocol team |
| [23](spec/core/ics-023-vector-commitments/README.md)          | Vector Commitments         | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go), [ibc-rs](https://github.com/cosmos/ibc-rs) | Protocol team |
| [24](spec/core/ics-024-host-requirements/README.md)           | Host Requirements          | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go), [ibc-rs](https://github.com/cosmos/ibc-rs) | Protocol team |
| [25](spec/core/ics-025-handler-interface/README.md)           | Handler Interface          | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go), [ibc-rs](https://github.com/cosmos/ibc-rs) | Protocol team |
| [26](spec/core/ics-026-routing-module/README.md)              | Routing Module             | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go), [ibc-rs](https://github.com/cosmos/ibc-rs) | Protocol team |
| [33](spec/core/ics-033-multi-hop/README.md)                   | Multi-hop Messaging        | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go) | Protocol team |

#### Light Clients

| Interchain Standard Number                                      | Standard Title             | Stage | Implementations | Maintainer    |
| --------------------------------------------------------------- | -------------------------- | ----- | --------------- | ------------- |
| [6](spec/client/ics-006-solo-machine-client/README.md)          | Solo Machine Client        | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go/tree/main/modules/light-clients/06-solomachine) | Protocol team |
| [7](spec/client/ics-007-tendermint-client/README.md)            | Tendermint Client          | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go/tree/main/modules/light-clients/07-tendermint), [ibc-rs](https://github.com/cosmos/ibc-rs/tree/main/ibc-clients/ics07-tendermint) | Protocol team |
| [8](spec/client/ics-008-wasm-client/README.md)                  | Wasm Client                | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go/tree/main/modules/light-clients/08-wasm), [ibc-rs](https://github.com/cosmos/ibc-rs/tree/main/ibc-clients/ics08-wasm) | Protocol team / [Composable Finance](https://www.github.com/ComposableFi) |
| [9](spec/client/ics-009-loopback-cilent/README.md)       | Loopback Client            | Draft | [ibc-go](https://github.com/lfdt-ibc/ibc-go/tree/main/modules/light-clients/09-localhost) | Protocol team |
| [10](spec/client/ics-010-grandpa-client/README.md)              | GRANDPA Client             | Draft | | [Octopus Network](https://oct.network) |

#### Relayer

| Interchain Standard Number                                       | Standard Title             | Stage | Implementations | Maintainer    |
| ---------------------------------------------------------------- | -------------------------- | ----- | --------------- | ------------- |
| [18](spec/relayer/ics-018-relayer-algorithms/README.md)          | Relayer Algorithms         | Finalized | [go-relayer](https://github.com/cosmos/relayer), [rust-relayer](https://github.com/informalsystems/hermes), [ts-relayer](https://github.com/confio/ts-relayer) | Protocol team |

#### App

| Interchain Standard Number                               | Version | Standard Title          | Stage     | Implementations                                                                                                           | Maintainer         |
| -------------------------------------------------------- | ------- | ----------------------- | --------- | ------------------------------------------------------------------------------------------------------------------------- | ------------------ |
| [20](spec/app/ics-020-fungible-token-transfer/README.md) | v1      | Fungible Token Transfer | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go/tree/main/modules/apps/transfer), [ibc-rs](https://github.com/cosmos/ibc-rs/tree/main/ibc-apps/ics20-transfer)    | Protocol team      |
| [20](spec/app/ics-020-fungible-token-transfer/deprecated/README.md) | v2      | Fungible Token Transfer | DEPRECATED |  | Protocol team      |
| [27](spec/app/ics-027-interchain-accounts/README.md)     | v1      | Interchain Accounts     | Candidate | [ibc-go](https://github.com/lfdt-ibc/ibc-go/tree/main/modules/apps/27-interchain-accounts)                                  | Protocol team      | 
| [28](spec/app/ics-028-cross-chain-validation/README.md)  | v1      | Cross-Chain Validation  | Candidate | [interchain-security](https://github.com/cosmos/interchain-security/tree/main)                                            | Cosmos Hub team    |
| [29](spec/app/ics-029-fee-payment)                       | v1      | General Relayer Incentivization Mechanism | DEPRECATED |                                                   | Protocol team      |
| [30](spec/app/ics-030-middleware)                        | v1      | IBC Application Middleware | N/A      | N/A                                                                                                                       | Protocol team      |
| [31](spec/app/ics-031-crosschain-queries)                | v1      | Cross-Chain Queries     | Draft     | N/A                                                                                                                       | Protocol team      |
| [32](https://github.com/strangelove-ventures/async-icq)  | v1      | Interchain Queries      | Candidate | [async-icq](https://github.com/strangelove-ventures/async-icq)                                                            | [Strangelove Ventures](https://strange.love) |
| [100](spec/app/ics-100-atomic-swap)                      | v1      | Interchain Atomic Swap  | Candidate | [ibcswap](https://github.com/ibcswap/ibcswap)                                                                             | [Side Labs](https://side.one) |
| [721](spec/app/ics-721-nft-transfer)                     | v1      | Non-Fungible Token Transfer | Candidate | [nft-transfer](https://github.com/bianjieai/nft-transfer)                                                                 | [IRIS Network](https://www.irisnet.org) |

## Translations

The Interchain Standards are also translated into the following languages:

- [Chinese](https://github.com/octopus-network/ibc-spec-cn)

## Archive Papers

- [The Interblockchain Communication Protocol: An Overview, 2022](https://github.com/lfdt-ibc/ibc/blob/31f41387942ee71188b6a9799d1a55849e008c97/archive/papers/2020-05/build/paper.pdf)
- [IBC Protocol Specification, 2017](https://github.com/lfdt-ibc/ibc/blob/31f41387942ee71188b6a9799d1a55849e008c97/archive/v0_3_1_IBC.pdf)
