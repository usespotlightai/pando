# Changelog

## 0.1.0 (2026-12-20)

First release. Pando gives each agent run a writable branch of a shared workspace, stored in S3: a new branch is one small ref object, the host fetches only what the run reads, and any host with the bucket can open any branch.

### Features

* Serve a branch as a ublk block device, or over FUSE with a loop device (`attach --fuse`). FUSE mounts survive restarts of `pando serve`.
* A Docker volume plugin: `docker volume create -d pando` makes, opens and checkpoints branches through `pando serve`.
* One store per org: credentials from the AWS chain or a refreshed file, caches bound to one store, and `pando purge`.
* A stable CLI for programs: `--json` events, exit statuses that name the failure, and `check-host`.
* `pando status` shows each attached branch's upload lag.
* Bound the cache with `--cache-budget`.
* GC per store, with `gc --delete` only on a versioned bucket, and a daily report-only GC unit.
* Run on AgentCore Runtime V2: FUSE and loop frontend, instance credentials.
* S3: sign with a session token, or with the instance role from the metadata service.
* Release binaries for x86_64 and aarch64 Linux, a checksum-checked `install.sh`, and systemd units.

### Reliability

* A host that crashes mid-write, mid-handoff or mid-base-build keeps its acknowledged writes and leaves no half-built image.
* Device I/O stays bounded while the store is unreachable, and never waits on the store under a lock.
* Writes fail cleanly when the local disk is full.
* Uploads retry a refused request for about two minutes, then stop; a store's 409 Conflict is retried.
* Checkpoints finish on a slow uplink, and the volume plugin keeps answering while they run.
* The volume plugin waits for a restarting `pando serve`, and keeps a volume while a copy into a running container still uses it.
* `pando refs` and the volume plugin no longer fail while another host deletes a branch.
* The volume plugin recovers a ublk device left stopped by a restart, and a restart during a release no longer locks the volume out for a day.
* `pando serve` finishes an attach's publish before it exits, and logs any work it cuts off.
* Volumes attached at once each get a ublk device of their own, and a checkpoint during a `pando serve` restart attaches the volume again first.
* Without TLS root certificates, S3 errors say to install `ca-certificates` or set `SSL_CERT_FILE`.
* A branch made again under a deleted name starts clean, and branch delete removes only the version it read.
* GC keeps every copy of a chunk a branch still reaches.
* Memory for pending writes and the cache's object log stays within bounds under constant churn.
* url 2.5.9 (RUSTSEC-2026-0592).

### Performance

* Dirty writes stay in the journal, not in chunk buffers, and ublk writes are fast again.
* Volume create and remove read only the ref they need, so they stay fast in a store with many branches.
* The volume plugin keeps a volume attached for 30 s after its last unmount (`--release-after`), so `docker cp` and a container start no longer reattach it.
* A small publish makes fewer store round trips: a detach closes the write log in its last ref update.
