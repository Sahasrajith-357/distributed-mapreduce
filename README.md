# Distributed MapReduce

A fault-tolerant MapReduce implementation in Go. A coordinator and a pool of workers run as separate processes and communicate over TCP. Input, intermediate, and final data all live in S3-compatible object storage (tested against SeaweedFS locally, compatible with AWS S3 unchanged). The system tolerates workers crashing in the middle of a task, and it guarantees correct output by committing every write to a unique key and letting the coordinator bless exactly one winner per task.

It runs three ways: as local processes, as a Docker Compose stack, and as a Kubernetes deployment via a Helm chart. The container image is a multi-stage build of around 240MB.

It is a from-scratch reimplementation built to understand the MapReduce paper by Dean and Ghemawat, extended from a single-machine model into a real distributed system that runs across processes over the network, with a shared object store instead of a shared filesystem, and orchestrated on Kubernetes.

For the full story behind the design, see the accompanying blog post: [Distributed MapReduce from scratch](https://concurrency-in-go.hashnode.dev/distributed-mapreduce-from-scratch).

## What it does

Given a set of input files and a user-supplied Map and Reduce function, the system splits the work into map tasks and reduce tasks, runs them in parallel across as many workers as you launch, and produces output identical to a single-machine sequential run. It keeps making progress even when workers die partway through their work.

The classic word-count example is included. Map emits (word, "1") for every word, Reduce sums the counts per word. Swapping in a different application is just a different plugin.

## How it works

**Coordinator and workers.** The coordinator is the control plane. It holds all task state, hands out tasks in response to worker requests, and decides when the job is done. It never moves object data itself. Workers are the data plane. They ask for a task, read their input from object storage, run the user's Map or Reduce, write their output back to object storage, and report to the coordinator. Workers hold no authoritative state and have no identity; any worker can run any task, so losing one costs nothing but the work that was in flight. Because input, intermediate, and final data all live in object storage rather than on any local disk, workers are placement-independent: a worker can run anywhere and still reach everything it needs by key.

**The task lifecycle.** Every task is in the state idle, in progress, or completed. Assigning a task to a worker moves it to in progress and stamps the time. A completion report moves it to completed, but only if it was not already completed, which makes duplicate and late reports harmless. A background sweeper moves any task that has been in progress for more than ten seconds back to idle, so a crashed or stalled worker's task gets picked up by someone else. Completed is terminal, so the job always makes forward progress.

**The storage model.** Map output is partitioned into R buckets and written to object storage. Because two workers can end up running the same task (a slow worker gets reassigned, then finishes anyway), every write goes to a key unique to that execution attempt, so no two attempts can ever collide or corrupt each other. When a worker reports a task done, the coordinator records that attempt's keys as the official output for that task, but only for the first report to arrive. Later reports are ignored and their objects become harmless orphans. Because Map and Reduce are deterministic, every attempt produces identical bytes, so whichever attempt wins is always a correct answer.

**Finding the data.** Since output keys carry a per-attempt token that nobody can predict in advance, the coordinator keeps a registry mapping each task to its blessed keys. Reduce workers are handed the exact keys to read; they never guess a name. This registry is the same idea as the location bookkeeping in the original paper, and it comes back here for the same underlying reason: once a storage location depends on a runtime fact rather than on the task's identity, it is no longer derivable, a naming convention is no longer enough, and you need a registry.

**Fault tolerance.** The coordinator never tries to tell a crashed worker apart from a slow one. It cannot, and it does not need to. It only notices that a task has been in progress too long, and it reassigns it. Correctness under crashes comes from two properties working together: every write is published to a unique key so nothing is ever half-overwritten, and the functions are deterministic so all attempts agree. Duplicate execution is not prevented; it is made harmless.

**Startup robustness.** Every component tolerates its dependencies not being ready yet rather than crashing. The coordinator waits for input to appear before it begins, workers retry connecting to the coordinator while it is still coming up, and the input is marked complete with an explicit sentinel object so the coordinator never starts on a half-uploaded input set. This is what lets the whole system be brought up with a single command and assemble itself regardless of the order components start in.

## Repository layout

```
cmd/coordinator      coordinator entrypoint (main)
cmd/worker           worker entrypoint (main)
coordinator/         coordinator logic: task state, registry, RPC handlers, sweeper, GC
worker/              worker loop, map and reduce execution
s3store/             thin S3-compatible object-store client (used by both)
mrapps/              application plugins: wc.go (word count), crash.go (crash injection)
chart/               Helm chart for Kubernetes deployment
data/                public-domain Project Gutenberg texts, used as sample input
Dockerfile           multi-stage build for the coordinator/worker image
docker-compose.yml   Compose stack: SeaweedFS, input seed, coordinator, workers
run.sh               local orchestration helper for the manual path
```

## Requirements

- Go 1.21 or newer
- For the container path: Docker
- For the Kubernetes path: Docker, minikube (or any cluster), and Helm
- An S3-compatible object store. The Docker and Kubernetes paths run SeaweedFS for you; the manual path expects one running locally.

The credentials used throughout the examples are the development defaults `minioadmin` / `minioadmin`. They are fine for local use only. See the security note under Configuration.

## Quick start (Docker Compose)

The entire system runs with one command. Compose starts SeaweedFS, seeds the input into the bucket, launches the coordinator, and runs a pool of workers, all wired together and brought up in any order.

```bash
docker compose up --build --scale worker=4
```

The coordinator prints the final output locations when the job completes. To verify correctness, see [Verifying correctness](#verifying-correctness).

### Watching it survive crashes

The `crash.so` plugin runs the same word-count logic but randomly kills its own worker process mid-task, simulating machines that die during execution. Workers are restarted automatically through an exit-code-aware restart policy, their abandoned tasks are reassigned after a timeout, and the job still completes with correct output:

```bash
PLUGIN=/app/crash.so docker compose up --build --scale worker=5
```

### Tear down

```bash
docker compose down -v
```

## Deploy to Kubernetes (Helm)

The project ships a Helm chart that deploys the whole system to a cluster: SeaweedFS as a StatefulSet with a persistent volume, the coordinator and workers as Jobs, a Service so workers find the coordinator by name, and config split across a ConfigMap (endpoint, bucket) and a Secret (credentials). These steps target local minikube.

**1. Build the image and load it into the cluster.** minikube has its own image store separate from your host's, so the locally built image must be loaded in; the pods use `imagePullPolicy: IfNotPresent` so they use it rather than pulling from a registry.

```bash
docker build -t distributed-mapreduce .
minikube image load distributed-mapreduce
```

**2. Install the chart.**

```bash
helm install mr ./chart
```

**3. Seed the input into the object store.** This is a one-time bootstrap: the books are uploaded first, then a completion marker the coordinator waits for, so it never starts on a partial input set. The AWS CLI stalls on uploads to SeaweedFS (it sends checksum trailers SeaweedFS rejects), so these examples use rclone, which does not.

```bash
kubectl port-forward -n mapreduce svc/seaweedfs 8333:8333 &

docker run --rm -v "$(pwd)/data:/data:ro" --network host \
  -e RCLONE_CONFIG_S3_TYPE=s3 \
  -e RCLONE_CONFIG_S3_PROVIDER=Other \
  -e RCLONE_CONFIG_S3_ENDPOINT=http://127.0.0.1:8333 \
  -e RCLONE_CONFIG_S3_ACCESS_KEY_ID=minioadmin \
  -e RCLONE_CONFIG_S3_SECRET_ACCESS_KEY=minioadmin \
  --entrypoint sh rclone/rclone -c "
    rclone copy /data s3:mapreduce/input/ --include '*.txt' &&
    echo complete | rclone rcat s3:mapreduce/input/_COMPLETE
  "
```

**4. Watch it complete.** The coordinator discovers the input once the marker appears, the workers run, and the Jobs finish.

```bash
kubectl get jobs -n mapreduce
kubectl logs -n mapreduce job/coordinator | tail -20
```

**5. Run the crash demo, or change the worker count,** by overriding chart values, with no file edits:

```bash
helm upgrade mr ./chart --set worker.plugin=crash.so --set worker.parallelism=5 --set worker.backoffLimit=100
```

**6. Tear everything down** with one command:

```bash
helm uninstall mr && kubectl delete namespace mapreduce
```

## Running without Docker (manual)

Start a local S3-compatible store (SeaweedFS shown) and build everything:

```bash
# SeaweedFS all-in-one: master, volume, filer, and S3 gateway on port 8333
AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin \
  weed server -s3 -dir=/tmp/seaweedfs-data -ip.bind=0.0.0.0

go build -o bin/coordinator ./cmd/coordinator
go build -o bin/worker ./cmd/worker
go build -buildmode=plugin -o wc.so ./mrapps/wc.go
go build -buildmode=plugin -o crash.so ./mrapps/crash.go
```

Seed the input into the bucket (the coordinator reads input from object storage, so it must be uploaded first):

```bash
export S3_ENDPOINT=http://127.0.0.1:8333
export S3_BUCKET=mapreduce
export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin

docker run --rm -v "$(pwd)/data:/data:ro" --network host \
  -e RCLONE_CONFIG_S3_TYPE=s3 -e RCLONE_CONFIG_S3_PROVIDER=Other \
  -e RCLONE_CONFIG_S3_ENDPOINT=http://127.0.0.1:8333 \
  -e RCLONE_CONFIG_S3_ACCESS_KEY_ID=minioadmin \
  -e RCLONE_CONFIG_S3_SECRET_ACCESS_KEY=minioadmin \
  --entrypoint sh rclone/rclone -c "
    rclone copy /data s3:mapreduce/input/ --include '*.txt' &&
    echo complete | rclone rcat s3:mapreduce/input/_COMPLETE
  "
```

Then run the job with the helper script, which starts the coordinator, waits for it to be ready, launches auto-restarting workers, and cleans up on exit:

```bash
./run.sh 4 wc.so   # ./run.sh <worker-count> <plugin>
# crash demo:
./run.sh 5 crash.so
```

The input files under `data/` are public-domain texts from Project Gutenberg, included so the examples run on clone. The coordinator prints the blessed output keys when the job finishes.

## Verifying correctness

To prove the output is correct, including under crashes, compare it against a single-machine sequential run. Pull the final output objects from the store, merge them, and diff against the sequential baseline (adjust the endpoint if not port-forwarded).

```bash
# pull the final output objects
docker run --rm -v "$(pwd)/out:/out" --network host \
  -e RCLONE_CONFIG_S3_TYPE=s3 -e RCLONE_CONFIG_S3_PROVIDER=Other \
  -e RCLONE_CONFIG_S3_ENDPOINT=http://127.0.0.1:8333 \
  -e RCLONE_CONFIG_S3_ACCESS_KEY_ID=minioadmin \
  -e RCLONE_CONFIG_S3_SECRET_ACCESS_KEY=minioadmin \
  --entrypoint sh rclone/rclone -c "rclone copy s3:mapreduce /out --include 'mr-out-*'"

cat out/mr-out-* | sort > distributed.txt
diff distributed.txt sequential.txt && echo "IDENTICAL"
```

The output is byte-for-byte identical to the sequential run. Workers crash, the system reassigns and retries, and the answer is still exactly right.

## Garbage collection

Run the coordinator with `-gc` (the default in the Compose and Helm setups) and it deletes every object that is not a blessed final output once the job completes, cleaning up orphaned attempts and the intermediate data that reduce already consumed. After a job with GC enabled, the bucket contains exactly R final output objects and nothing else.

## Configuration

The coordinator and workers read storage configuration from the environment, so the same code runs against local SeaweedFS or real AWS S3 by changing only these values:

```bash
export S3_ENDPOINT=http://127.0.0.1:8333   # or an AWS S3 endpoint
export S3_BUCKET=mapreduce
export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin
```

Everything else is passed on the command line: the coordinator takes a bind port and a reduce-task count; each worker takes the coordinator's address and a plugin path. The coordinator discovers its input by listing the bucket, so input files are not passed as arguments.

The Helm chart exposes the same settings as chart values (`image`, `nReduce`, `worker.parallelism`, `worker.plugin`, `worker.backoffLimit`, `s3.endpoint`, `s3.bucket`, and the credentials), overridable with `--set`.

**Security note.** The credentials in these examples are development defaults committed for reproducibility. In production, credentials never belong in a repository, a Compose file, or chart values; use an externally managed Secret or a secrets operator. SeaweedFS also serves its S3 API with no authentication at all if credentials are absent, so credential injection is a correctness concern, not just a configuration one.

## A note on the object store

This project originally used MinIO. After MinIO delisted its community container images in late 2026, it was migrated to SeaweedFS, which is Apache-2.0 licensed with maintained public images. Because the whole system talks to storage through the S3 API rather than any vendor-specific client, the switch was a configuration change with no application code change, which is the point of building against the S3 API in the first place.

## Known simplifications

These are deliberate choices to keep the focus on the core distributed systems problem. Each is a place the design would grow for production:

- Each RPC dials a fresh connection; a production system would reuse a persistent connection and reach for gRPC past a single coordinator.
- There is a single coordinator with no failover, so it is a single point of failure. Removing that requires leader election like Raft, which is a separate system.
- Garbage collection runs after the job completes. Safe collection during a running job would require tracking every attempt's token to tell a finished loser apart from an attempt still in flight.
- Objects are held fully in memory rather than streamed, which caps a single object at available memory.
- Input is seeded into object storage by a one-time bootstrap step. In a production pipeline, input would already be in the object store, placed there by whatever upstream process produced it.

## Design notes

For the full story, including why the location registry disappears on a single machine and returns in the distributed setting, how duplicate execution is made harmless, and the failure-injection lessons learned while testing, see the accompanying blog post: [Distributed MapReduce from scratch](https://concurrency-in-go.hashnode.dev/distributed-mapreduce-from-scratch).

## License

MIT. See LICENSE.
