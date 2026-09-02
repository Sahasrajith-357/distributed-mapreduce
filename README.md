# Distributed MapReduce

A fault-tolerant MapReduce implementation in Go. A coordinator and a pool of workers run as separate processes and communicate over TCP. Intermediate and final data live in S3-compatible object storage (tested against MinIO locally, compatible with AWS S3 unchanged). The system tolerates workers crashing in the middle of a task, and it guarantees correct output by committing every write to a unique key and letting the coordinator bless exactly one winner per task.
Fully containerized with a multi-stage Docker build (~240MB image) and a Docker Compose setup that orchestrates MinIO, the coordinator, and a scalable worker fleet.

It is a from-scratch reimplementation built to understand the MapReduce paper by Dean and Ghemawat, extended from a single-machine model into a real distributed system that runs across processes over the network with a shared object store instead of a shared filesystem.

## What it does

Given a set of input files and a user-supplied Map and Reduce function, the system splits the work into map tasks and reduce tasks, runs them in parallel across as many workers as you launch, and produces output identical to a single-machine sequential run. It keeps making progress even when workers die partway through their work.

The classic word-count example is included. Map emits (word, "1") for every word, Reduce sums the counts per word. Swapping in a different application is just a different plugin.

## How it works

**Coordinator and workers.** The coordinator is the control plane. It holds all task state, hands out tasks in response to worker requests, and decides when the job is done. It never touches the data itself. Workers are the data plane. They ask for a task, read their input, run the user's Map or Reduce, write their output to object storage, and report back to the coordinator. Workers hold no authoritative state and have no identity; any worker can run any task, so losing one costs nothing but the work that was in flight.

**The task lifecycle.** Every task is in the state idle, in progress, or completed. Assigning a task to a worker moves it to in progress and stamps the time. A completion report moves it to completed, but only if it was not already completed, which makes duplicate and late reports harmless. A background sweeper moves any task that has been in progress for more than ten seconds back to idle, so a crashed or stalled worker's task gets picked up by someone else. Completed is terminal, so the job always makes forward progress.

**The storage model.** Map output is partitioned into R buckets and written to object storage. Because two workers can end up running the same task (a slow worker gets reassigned, then finishes anyway), every write goes to a key unique to that execution attempt, so no two attempts can ever collide or corrupt each other. When a worker reports a task done, the coordinator records that attempt's keys as the official output for that task, but only for the first report to arrive. Later reports are ignored and their objects become harmless orphans. Because Map and Reduce are deterministic, every attempt produces identical bytes, so whichever attempt wins is always a correct answer.

**Finding the data.** Since output keys carry a per-attempt token that nobody can predict in advance, the coordinator keeps a registry mapping each task to its blessed keys. Reduce workers are handed the exact keys to read; they never guess a name. This registry is the same idea as the location bookkeeping in the original paper, and it comes back here for the same underlying reason: once a storage location depends on a runtime fact that loses derivability rather than on the task's identity, a naming convention is no longer enough and you need a registry.

**Fault tolerance.** The coordinator never tries to tell a crashed worker apart from a slow one. It cannot, and it does not need to. It only notices that a task has been in progress too long, and it reassigns it. Correctness under crashes comes from two properties working together: every write is published to a unique key so nothing is ever half-overwritten, and the functions are deterministic so all attempts agree. Duplicate execution is not prevented; it is made harmless.

## Requirements

- Go 1.21 or newer
- A running MinIO server (or any S3-compatible store), and the MinIO client `mc`
  for setup and inspection

## Quick start

The entire system runs with one command using Docker. This starts MinIO, creates the bucket, launches the coordinator, and runs a pool of workers, all wired together automatically.

```bash
docker compose up --build --scale worker=4
```

The coordinator prints the final output locations when the job completes.

### Watching it survive crashes

The `crash.so` plugin runs the same word-count logic but randomly kills its own worker process mid-task, simulating machines that die during execution. Workers are restarted automatically (via an exit-code-aware restart policy), their abandoned tasks are reassigned after a timeout, and the job still completes with correct output:

```bash
PLUGIN=/app/crash.so docker compose up --build --scale worker=5
```

### Running without Docker

If you prefer to run the components directly, see [manual setup](#manual-setup) below, which starts MinIO and the binaries by hand.

## Manual Setup

Start MinIO and create a bucket:

```bash
mkdir minio-data
minio server ~/minio-data --console-address ":9001"
mc alias set local http://127.0.0.1:9000 minioadmin minioadmin #username, password = minioadmin, minioadmin (you can change it)
mc mb local/mapreduce
```

Build everything, including the application plugins:

```bash
go build -o bin/coordinator ./cmd/coordinator
go build -o bin/worker ./cmd/worker
go build -buildmode=plugin -o wc.so ./mrapps/wc.go
go build -buildmode=plugin -o crash.so ./mrapps/crash.go
```

Run the whole job with one command (starts the coordinator, waits for it to be ready, launches auto-restarting workers, and cleans up on exit):

```bash
./run.sh 4 wc.so  #./run.sh nreduce plugin
```
The input files under `data/` are public-domain texts from Project Gutenberg, included so the examples run on clone.
The coordinator prints the blessed output keys when the job finishes.

## Watching it survive crashes

This is the fault-tolerance mechanism in action. The `crash.so` plugin runs the same word-count logic but randomly kills its own process partway through a task, simulating workers that die mid-execution.

```bash
./run.sh 5 crash.so
```

Workers will die and be restarted automatically. The coordinator's sweeper reclaims their abandoned tasks after ten seconds, survivors re-run them, and the job still completes. To prove the output is correct despite all the crashes, compare it against a single-machine sequential run:

```bash
# pull the final output objects and merge them
rm -rf dist-out && mkdir dist-out
mc cp --recursive local/mapreduce/ dist-out/
cat dist-out/mr-out-* | sort > distributed.txt

# generate a sequential baseline from the same inputs, then diff
diff distributed.txt sequential.txt && echo "IDENTICAL"
```

The output is byte-for-byte identical to the sequential run. Workers crashed, the system reassigned and retried, and the answer was still exactly right.

## Garbage collection

Run the coordinator with `-gc` and it deletes every object that is not a blessed final output once the job completes, cleaning up orphaned attempts and the intermediate data that reduce already consumed. After a job with GC enabled, the bucket contains exactly R final output objects and nothing else.

## Configuration

The coordinator and workers read storage configuration from the environment, so the same code runs against local MinIO or real AWS S3 by changing only these environment variables.
values:

```bash
export S3_ENDPOINT=http://127.0.0.1:9000    # or an AWS S3 endpoint
export S3_BUCKET=mapreduce
export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin
```

Everything else is passed on the command line: the coordinator takes a bind port, a reduce-task count, and the input files; each worker takes the coordinator's address and a plugin path.

## Known simplifications

These are deliberate choices to keep the focus on the core distributed systems problem. Each is a place the design would grow for production:

- Input files are read from the local filesystem rather than object storage.
- Each RPC dials a fresh connection; a production system would reuse a persistent connection and reach for gRPC past a single coordinator.
- There is a single coordinator with no failover, so it is a single point of failure. Removing that requires leader election like Raft, which is a separate system.
- Garbage collection runs after the job completes. Safe collection during a running job would require tracking every attempt's token to tell a finished loser apart from an attempt still in flight.
- Objects are held fully in memory rather than streamed, which caps a single object at available memory.

## Design notes

For the full story, including why the location registry disappears on a single machine and returns in the distributed setting, how duplicate execution is made harmless, and the failure-injection lessons learned while testing, see the accompanying blog post: [blog](https://concurrency-in-go.hashnode.dev/distributed-mapreduce-from-scratch).

## License

MIT. See LICENSE.
