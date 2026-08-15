<div align="center">

# ⚡ Distributed File System (DFS)

### *High-Performance, Fault-Tolerant Chunked Storage & Streaming Engine in Go*

[![Go Version](https://img.shields.io/badge/Go-1.24+-00ADD8?style=for-the-badge&logo=go&logoColor=white)](https://golang.org/)
[![gRPC](https://img.shields.io/badge/gRPC-v1.60+-244c5a?style=for-the-badge&logo=grpc&logoColor=white)](https://grpc.io/)
[![Protocol Buffers](https://img.shields.io/badge/Protobuf-v3-4285F4?style=for-the-badge&logo=google&logoColor=white)](https://developers.google.com/protocol-buffers)
[![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](LICENSE)

---

[Key Features](#-key-features) •
[System Architecture](#-system-architecture) •
[Quick Start](#-quick-start) •
[Deep Dive & Protocols](#-deep-dive--protocol-flows) •
[Configuration](#-configuration) •
[Documentation](#-documentation)

</div>

---

## 🚀 Overview

**DFS** is an enterprise-grade, distributed object/file storage system engineered from scratch in **Go**. Inspired by modern distributed storage architectures (like GFS and HDFS), DFS provides chunk-based file slicing, peer-to-peer streaming replication, high-availability failover, and dual-session transaction atomicity over gRPC (HTTP/2).

Designed with production-ready patterns, DFS separates the **Control Plane** (Metadata & Cluster Membership) from the **Data Plane** (Chunk Storage & Parallel Replication Pipelines), maximizing read/write throughput while ensuring total data integrity with SHA-256 checksum validation.

---

## 🔥 Key Features

### 🛡️ Core Reliability & Storage
- **Dynamic Chunking Pipeline**: Files are seamlessly partitioned into configurable 8MB (up to 64MB) chunks for parallel processing.
- **SHA-256 Data Integrity**: End-to-end checksum verification at chunk boundaries to eliminate silent data corruption (bit rot).
- **Streamlined Peer Replication**: Primary-to-replica streaming pipeline ($N=3$ default factor) minimizes client network overhead.
- **Dual-Session Atomicity**: Isolated Metadata and Streaming sessions guarantee transactional commit semantics (`UploadStart` $\to$ `StreamChunk` $\to$ `UploadCommit`).

### ⚡ Resilience & Client Networking
- **Rotating Client Connection Pool**: Intelligent client-side connection pooling with load-balanced round-robin selection.
- **Instant Fault-Tolerance**: Automatic node failover with transparent retry loops across redundant DataNodes.
- **Active Cluster Telemetry**: 2-second heartbeat loops with incremental node registration and metadata health checks.
- **Asynchronous Garbage Collection**: Background GC workers for soft-deleted file cleanup and orphaned chunk reclamation.

---

## 🏗️ System Architecture

DFS uses a strict separation between metadata management (Coordinator) and actual file payload handling (DataNodes).

### High-Level Topology

```mermaid
flowchart TB
    subgraph Client["Client Layer (Go SDK / CLI)"]
        C["Client Application"]
        CP["Client Connection Pool<br/><i>(Failover & Load Balancing)</i>"]
        C --> CP
    end

    subgraph ControlPlane["Control Plane (Coordinator)"]
        COORD["Coordinator Node<br/>• Metadata Store & Registry<br/>• Session Manager<br/>• Cluster State Selector"]
    end

    subgraph DataPlane["Data Plane (Storage Cluster)"]
        DN1["DataNode 1 (Primary)<br/>• Chunk Store<br/>• Local GC"]
        DN2["DataNode 2 (Replica)<br/>• Chunk Store"]
        DN3["DataNode 3 (Replica)<br/>• Chunk Store"]
    end

    CP <--"1. Fetch Metadata & Allocations"--> COORD
    CP == "2. Parallel Stream Chunks" ==> DN1
    DN1 -. "3. Pipeline Replication" .-> DN2
    DN2 -. "Pipeline Replication" .-> DN3

    DN1 -. "Heartbeat & Stats (2s)" .-> COORD
    DN2 -. "Heartbeat & Stats (2s)" .-> COORD
    DN3 -. "Heartbeat & Stats (2s)" .-> COORD

    style COORD fill:#1e293b,color:#f8fafc,stroke:#3b82f6,stroke-width:2px
    style DN1 fill:#0f172a,color:#f8fafc,stroke:#10b981,stroke-width:2px
    style DN2 fill:#0f172a,color:#f8fafc,stroke:#10b981,stroke-width:2px
    style DN3 fill:#0f172a,color:#f8fafc,stroke:#10b981,stroke-width:2px
    style CP fill:#1e1b4b,color:#f8fafc,stroke:#8b5cf6,stroke-width:2px
```

---

## 🔄 Deep Dive & Protocol Flows

### 1. File Upload Sequence (Pipeline Replication)
```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant Coord as Coordinator
    participant DN1 as Primary DataNode
    participant DN2 as Replica DataNode

    Client->>Coord: CreateUploadSession(Filename, Size)
    Coord-->>Client: Session ID + Chunk Locations (DN1, DN2)
    
    Client->>DN1: OpenUploadStream(ChunkID, SessionID)
    DN1->>DN2: OpenReplicationStream(ChunkID)
    
    loop Streaming Data Blocks
        Client->>DN1: Send Data Buffer + SHA-256
        DN1->>DN2: Forward Data Buffer
    end
    
    DN2-->>DN1: Ack Replication Complete
    DN1-->>Client: Ack Chunk Uploaded
    Client->>Coord: CommitUploadSession(SessionID)
    Coord-->>Client: Upload Success
```

---

## 📊 Feature Matrix

| Feature | Status | Implementation Details |
| :--- | :---: | :--- |
| **Chunked Upload/Download** | ✅ Completed | Parallel multi-chunk processing (8MB–64MB) |
| **Stream-based Replication** | ✅ Completed | Peer-to-peer primary $\to$ replica pipeline |
| **Connection Pooling** | ✅ Completed | Thread-safe connection pool with health-aware retry |
| **Heartbeat & Membership** | ✅ Completed | 2s periodic keepalive & dynamic node discovery |
| **Garbage Collection** | ✅ Completed | Async background orphan chunk scanner & purge |
| **Directory Metadata / List** | 🚧 In Progress | Recursive file listing & path hierarchy |
| **Persistent Metadata Store** | 🚧 In Progress | etcd / Raft distributed metadata consensus |
| **Authentication & TLS** | 📋 Planned | JWT role-based access & encrypted wire protocol |

---

## ⚡ Quick Start

### Prerequisites
- **Go** `1.24.4+`
- **Docker** & **Docker Compose**
- **Make** CLI

### 1. Launch 7-Node Local Cluster (1 Coordinator + 6 DataNodes + E2E Tests)
Run the automated multi-container testbed with a single command:

```bash
# Spins up full cluster and executes end-to-end integration tests
make e2e
```

### 2. View Real-Time Logs
```bash
tail -f ./logs/e2e_run.log
```

### 3. Teardown Cluster
```bash
make e2e-down
```

---

## 🛠️ Development & Tooling

```bash
# Setup protobuf & gRPC code generation tools
make dev-setup

# Run all unit tests with race detector
make test

# Regenerate Protocol Buffers (after modifying .proto files)
make clean && make proto
```

---

## 📁 Repository Structure

```
dfs/
├── cmd/                   # Application Entry Points
│   ├── coordinator/       # Metadata Coordinator Server
│   ├── datanode/          # DataNode Storage Server
│   └── client/            # CLI Client Utility
├── internal/              # Core Business Logic
│   ├── client/            # Go Client SDK (Uploader / Downloader)
│   ├── clients/           # gRPC Client Wrappers & Mocks
│   ├── cluster/           # Cluster State Management & Node Selection
│   ├── coordinator/       # Metadata Management & Control Services
│   ├── datanode/          # Storage Services & Replication Pipelines
│   └── storage/           # Chunk Storage Engine & SHA-256 Hasher
├── pkg/                   # Public & Reusable Packages
│   ├── proto/             # Compiled Protocol Buffers & gRPC Stubs
│   ├── client_pool/       # High-Performance Connection Pool
│   ├── logging/           # Structured `slog` Logger
│   └── streaming/         # Bidirectional Stream Handler & Backpressure
├── deploy/                # Docker & Multi-Node Cluster Orchestration
├── docs/                  # In-Depth Technical Specification Specs
└── tests/                 # End-to-End Integration Suite
```

---

## ⚙️ Configuration Reference

DFS is fully configurable via Environment Variables and YAML manifests:

### Service Discovery (Environment Variables)
```env
# Coordinator Connection Settings
COORDINATOR_HOST=coordinator
COORDINATOR_PORT=8080

# Logging & Environment
LOG_LEVEL=info
ENVIRONMENT=development

# DataNode Self-Registration
DATANODE_HOST=datanode1
DATANODE_PORT=8081
```

### Cluster Settings (`configs/coordinator.yaml`)
```yaml
coordinator:
  chunk_size: 8388608        # 8MB default chunk size
  metadata:
    commit_timeout: "5m"      # Maximum upload session lifecycle
```

---

## 📖 Complete Documentation Index

For deep architectural insights, consult the dedicated technical guides:

- 🏛️ **[System Architecture](docs/architecture.md)** — Comprehensive breakdown of cluster roles & data pipelines.
- 📐 **[System Design](docs/design.md)** — Low-level engineering decisions & distributed patterns.
- 📡 **[Wire Protocol](docs/protocol.md)** — Full gRPC & Protobuf API specification.
- ⚙️ **[Configuration Reference](docs/configuration.md)** — Exhaustive list of configuration variables.
- 🗺️ **[Development Roadmap](docs/roadmap.md)** — Upcoming milestones and production features.

---

## 👤 Author

Developed with ❤️ by **Pratham Wadiyar**

- **GitHub:** [@Prathamwadiyar](https://github.com/Prathamwadiyar)
- **Repository:** [Distributed-File-System](https://github.com/Prathamwadiyar/Distributed-File-System)

---

<div align="center">
  <sub>Licensed under the <a href="LICENSE">MIT License</a>.</sub>
</div>
