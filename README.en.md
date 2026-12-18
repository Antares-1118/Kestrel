<p align="center">
  <img src="assets/kestrel-logo.png" alt="Kestrel Logo" width="900">
</p>

<p align="center"><a href="README.md">简体中文</a> | <strong>English</strong></p>

<p align="center"><strong>A key-value storage and vector search service written in C / C++</strong></p>
<p align="center">Key-value Engine with Similarity search, Tunable, REplication, and Local persistence</p>

## Introduction

Kestrel combines key-value storage and approximate nearest neighbor search in one service. It uses NtyCo coroutines to handle network connections, exposes a RESP2 interface, and provides a separate Python gRPC gateway for clients in other languages.

The project implements networking, memory management, storage engines, persistence, and replication, making it useful for learning and further development. Recorded benchmarks outperform Redis in several tested workloads; see the [performance report](docs/PERFORMANCE.md) for measurements and their scope.

## Features

- **Multiple KV engines**: choose a hash table, red-black tree, skip list, or array through configuration.
- **Vector search**: HNSW indexing powered by hnswlib, with vector insertion, retrieval, deletion, and nearest neighbor search.
- **Persistence**: RDB snapshots, AOF incremental logs, and vector index save/load support. `SAVE` starts a background save.
- **Primary/replica replication**: full synchronization and incremental replication, with sendfile or RDMA for full transfers and network or eBPF for incremental forwarding.
- **Memory management**: a custom memory pool, the system allocator, or jemalloc.
- **Client interfaces**: a command-line client, RESP2, and a separate gRPC gateway.

## Quick Start

### Requirements

The current build targets Linux and requires GCC, G++ with C++17 support, Make, and Clang with BPF target support.

On Ubuntu / Debian, install the build dependencies:

```bash
sudo apt update
sudo apt install build-essential clang llvm liburing-dev libibverbs-dev \
  libbpf-dev libelf-dev zlib1g-dev
```

The default `make` target also builds RDMA code, the eBPF forwarder, and the BPF object, so their development libraries are required even when using ordinary network replication. Running RDMA requires a working RDMA device or software environment. Loading eBPF probes requires kernel support and appropriate privileges.

### Build

Clone the repository with `--recurse-submodules`, or initialize submodules in an existing checkout:

```bash
git submodule update --init --recursive
make -j"$(nproc)"
```

Main executables:

| Program | Purpose |
| --- | --- |
| `kvstore` | Storage service |
| `kvs_forwarder` | Separate eBPF incremental forwarding process |

The custom memory pool is enabled by default. Clean the build before switching allocators:

```bash
make clean
make MEMORY=system
# For jemalloc, install libjemalloc-dev first, then run make MEMORY=jemalloc
```

### Run and Connect

From the project root:

```bash
./kvstore
# Or specify a configuration file
./kvstore ./config/config.ini
```

Connect using the bundled client (the default port is `2000`):

```bash
./kvs_client 127.0.0.1 2000
```

Try the basic KV commands:

```text
SET hello world
GET hello
MOD hello kestrel
EXIST hello
DEL hello
SAVE
```

`SET` inserts a new key and returns `EXIST` if the key already exists. Use `MOD` to update an existing key. A successful `SAVE` response means background saving has started; it does not indicate that persistence has completed.

## Configuration

The main configuration file is [`config/config.ini`](config/config.ini). Defaults include the HASH engine, RDB persistence, the master role, and an enabled 128-dimensional cosine vector index.

| Setting | Description / Values |
| --- | --- |
| `conn_info.port` | Service port; default `2000` |
| `kvs_engine.ENGINE` | `HASH`, `RBTREE`, `SKIPTABLE`, or `ARRAY` |
| `file.file_path` | Persistence file path; default `kvs_file` |
| `persistence_mode.PERSISTENCE_MODE` | `RDB` or `AOF` |
| `replication.role` | `master` or `slave` |
| `replication.master_host` | Primary address used by the replica |
| `replication.sync_transport` | `sendfile` or `rdma` |
| `replication.replication_mode` | `network` or `ebpf` |
| `vector.vector_enabled` | Whether to create a vector index at startup |
| `vector.vector_dim` | Vector dimensions; default `128` |
| `vector.vector_capacity` | Initial index capacity; default `100000` |
| `vector.vector_metric` | Distance metric; default `cosine` |
| `vector.vector_m` | HNSW graph connectivity parameter; default `16` |
| `vector.vector_ef_construction` | Index construction parameter; default `200` |
| `vector.vector_ef_search` | Search parameter; default `200` |

For replication deployments, replace the example IP addresses with your actual addresses and use separate data files for each instance. Replicas reject client writes. The eBPF forwarder uses its own configuration file, [`config/forwarder.ini`](config/forwarder.ini).

## Vector Search

Vector and KV commands use the same service port:

| Command | Purpose |
| --- | --- |
| `VCREATE metric dimension capacity` | Create an index; no index may already exist |
| `VADD id value x1 ... xN` | Insert a vector and its associated value |
| `VGET id` | Retrieve a vector record |
| `VDEL id` | Delete a vector record |
| `VSEARCH k x1 ... xN` | Find the k nearest records |
| `VSAVE` | Save the vector index |
| `VLOAD` | Load the vector index; the current index must be empty; unavailable in AOF mode |

For `VADD` and `VSEARCH`, the number of vector components must match the index dimensions. The default configuration creates an index at startup, so vectors can be inserted directly. To create an index manually with `VCREATE`, set `vector_enabled` to `0` and restart first.

## gRPC Gateway

The gateway runs as a separate Python process and translates protobuf requests into RESP requests. It supports Set, Get, Delete, VectorAdd, VectorGet, VectorDelete, VectorSearch, and Save.

See the [gateway guide (Chinese)](gateway/README.md) for installation, protocol generation, and startup instructions. The interface is defined in [`kvstore.proto`](gateway/proto/kvstore.proto).

## Tests and Benchmarks

The [performance report (Chinese)](docs/PERFORMANCE.md) covers KV engines, persistence, memory allocation, replication, pipelining, and vector search, with recorded measurements and test methodology.

```bash
# Run vector engine tests
make test-vector

# Build test and benchmark tools
make -C test
```

The `test/` directory also contains tools for insertion, retrieval, long requests, memory usage, and vector benchmarks. For instructions on transfer experiments, see [FULLSYNC.md (Chinese)](test/FULLSYNC.md). Results depend on hardware, kernel, configuration, and dataset size; benchmark your target environment.

## Project Structure

```text
assets/             Logo and other static assets
config/             Service and forwarder configuration
src/
├── client/         Command-line client
├── RESP2/          Protocol parsing
├── network/        Coroutine network service
├── kvengine/       KV engines and HNSW vector index
├── persist/        Snapshots, logs, and background saving
└── replication/    Full sync, incremental replication, and eBPF forwarding
gateway/            Python gRPC gateway and protobuf definitions
test/               Tests and benchmark tools
NtyCo/              Coroutine library submodule
```

## Acknowledgments

- [NtyCo](https://github.com/wangbojing/NtyCo): coroutine networking library.
- [hnswlib](https://github.com/nmslib/hnswlib): HNSW approximate nearest neighbor search library.

Refer to the respective component directories and upstream repositories for third-party licenses and terms of use.
