# DCache

A Redis-compatible in-memory cache in Go. It serves 120,000+ GETs a second over TCP at under 1ms p99, and recovers its data after a crash.

- **80+ commands** across strings, lists, hashes, sets and key expiry
- **Redis protocol (RESP)**, so you can talk to it with `redis-cli`
- **Crash recovery** from an append-only log and checksummed (CRC-32C) snapshots
- **256-shard map**, so clients working on different keys rarely wait for the same lock
- **Prometheus metrics** with per-command latency histograms, plus a Docker Compose stack with Grafana

## Performance

Measured over TCP with 50 connections and no pipelining:

| Operation | Throughput | p50 | p99 |
|-----------|------------|-----|-----|
| GET | ~124,000 ops/sec | 0.39 ms | 0.8 ms |
| SET | ~84,000 ops/sec | 0.42 ms | 2.4 ms |

After a `kill -9`, it replayed a 500,000-command log and restored all 100,000 keys in 183 ms.

*Median of 3 runs on an Apple M5 Pro, with the client on the same machine, 100,000 keys, 3-byte values and the append-only log on (fsync every second).*

`make redis-bench` runs a similar test with `redis-benchmark`, with the log off. `make bench` times the map on its own, without the network or protocol.

## Quick start

Requires Go 1.25.6 or newer.

```bash
git clone https://github.com/aravinth-kanesh/distributed-cache
cd distributed-cache
make build
./dcache
```

Then, from another terminal:

```bash
redis-cli SET mykey "hello"
redis-cli GET mykey
```

To run it with Prometheus and Grafana:

```bash
docker compose up --build
# dcache on :6379, metrics on :9090, Prometheus on :9091, Grafana on :3000
```

## How it works

```
Client -> TCP server (one goroutine per connection)
       -> RESP parser
       -> command handler -> append-only log, metrics
       -> 256-shard map (one RWMutex per shard)
```

- **Sharding:** xxHash picks the shard with a bit mask (`hash & 0xFF`). `RENAME` can need two shards, so it always locks them in address order to avoid deadlocks.
- **Durability:** a background goroutine writes commands to the append-only log and syncs it every second by default, so a crash can lose the last second or so of writes.
- **Recovery:** on startup it loads the latest snapshot, then replays the log.
- **Expiry:** expired keys are removed when they're next read, so there's no background scan, but unread keys hold memory until then.

The reasoning behind each choice is in [docs/design-decisions.md](docs/design-decisions.md).

## Known limitations

- Replication (`--replicaof`) is asynchronous. Writes made during a replica's first sync can be applied twice, which matters for commands like `INCR`, and simultaneous writes to the same key can reach replicas in a different order.
- If writes arrive faster than the disk can keep up and the log's buffer fills, entries are dropped from the log with a warning. They stay in memory, but wouldn't survive a crash.

## Configuration

| Flag | Default | Description |
|------|---------|-------------|
| `--port` | `6379` | TCP port |
| `--maxclients` | `10000` | Maximum concurrent connections |
| `--timeout` | `300` | Idle connection timeout (seconds) |
| `--dir` | `data/` | Data directory |
| `--appendonly` | `true` | Enable the append-only log |
| `--aof-fsync` | `everysec` | `always`, `everysec` or `no` |
| `--save-interval` | `300` | Snapshot interval in seconds (0 = off) |
| `--metrics-port` | `9090` | Prometheus port (0 = off) |

## Supported commands

- **Server:** PING, ECHO, QUIT, SELECT, INFO, COMMAND, DBSIZE, FLUSHDB, FLUSHALL
- **Keys:** DEL, EXISTS, EXPIRE, PEXPIRE, PEXPIREAT, TTL, PTTL, PERSIST, TYPE, RENAME, KEYS
- **Strings:** GET, SET (EX/PX/NX/XX), SETNX, GETSET, MGET, MSET, INCR, INCRBY, DECR, DECRBY, INCRBYFLOAT, APPEND, STRLEN, GETRANGE, SETRANGE
- **Lists:** LPUSH, RPUSH, LPOP, RPOP, LLEN, LINDEX, LRANGE, LSET, LTRIM, LREM, LINSERT, LPUSHX, RPUSHX, LMOVE
- **Hashes:** HSET, HGET, HGETALL, HDEL, HEXISTS, HLEN, HKEYS, HVALS, HMGET, HMSET, HSETNX, HINCRBY, HINCRBYFLOAT, HSTRLEN
- **Sets:** SADD, SREM, SISMEMBER, SMISMEMBER, SMEMBERS, SCARD, SPOP, SRANDMEMBER, SMOVE, SUNION, SUNIONSTORE, SINTER, SINTERSTORE, SINTERCARD, SDIFF, SDIFFSTORE
- **Persistence:** BGSAVE, BGREWRITEAOF, LASTSAVE

## Tests

```bash
make test    # unit tests with the race detector
```
