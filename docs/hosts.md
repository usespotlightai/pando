# Running Pando on a host

Each attached branch is one instance of the systemd template unit
[`pando-attach@.service`](../packaging/systemd/pando-attach@.service). The unit restarts a
daemon that crashed or drained, and it attaches the branch again after a reboot.

## Install

Each [release](https://github.com/usespotlightai/pando/releases) has an archive for x86_64 and
for aarch64 Linux, `install.sh`, and `SHA256SUMS` over all of them. The binaries need glibc
2.39 or newer (Ubuntu 24.04, Debian 13), a kernel with ublk, and CA certificates (the
`ca-certificates` package, or `SSL_CERT_FILE` naming a PEM bundle) to reach the store over
HTTPS. To install release 0.1.0:

```
curl -fsSLO https://github.com/usespotlightai/pando/releases/download/v0.1.0/install.sh
curl -fsSLO https://github.com/usespotlightai/pando/releases/download/v0.1.0/SHA256SUMS
sha256sum -c --ignore-missing SHA256SUMS
sudo bash install.sh 0.1.0
```

`install.sh` fetches the archive for this machine, checks it against `SHA256SUMS`, and unpacks
it to `/usr/local/lib/pando/<version>`. It points `/usr/local/bin/pando` at it, installs the
unit, runs `systemctl daemon-reload`, and creates `/etc/pando/attach`. `--from DIR` takes the
archive and `SHA256SUMS` from a directory instead, for host images built without network access.
`SHA256SUMS` comes from the same release as the files it covers, so it catches a corrupt
download, not a release someone replaced. `gh attestation verify <file> --repo
usespotlightai/pando` checks that a file, `install.sh` or an archive, was built by this
repository's release workflow from a commit on main.

| Path | Holds |
|---|---|
| `/usr/local/lib/pando/<version>/` | each installed release: the binary and the unit |
| `/usr/local/bin/pando` | a link to the current release's binary |
| `/etc/systemd/system/pando-attach@.service` | the unit that serves a branch |
| `/etc/systemd/system/pando-gc@.service`, `pando-gc@.timer` | the daily GC of one store, off until enabled for it (see [GC](#gc)) |
| `/etc/pando/pando.env` | the host's settings, mode 0600: `S3_BUCKET`, `S3_ENDPOINT`, `S3_REGION`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` and `S3_SESSION_TOKEN`, or `S3_CREDENTIALS` set to `instance`, `aws` or `file` (see [tenancy.md](tenancy.md#credentials)), and `PANDO_ARGS` for global flags such as `--cache` |
| `/etc/pando/attach/<name>.env` | one branch: `PANDO_BRANCH`, `PANDO_DEVICE` (`/dev/ublkbN`), and `PANDO_ATTACH_ARGS` for the other `attach` flags, such as `--remote`, `--dm`, `--images` and `--state` |
| `/etc/pando/gc/<store>.env` | one store's GC, mode 0600: `PANDO_GC_ARGS` for its `gc` flags, such as `--remote` and `--delete`, and the store's credentials when they differ from the host's |
| `/var/cache/pando-gc/<store>/` | the cache of `pando-gc@<store>.service` |
| `/etc/systemd/system/pando-serve@.service` | the host daemon of one store, for Docker volumes, off until enabled for it (see [Docker volumes](#docker-volumes)) |
| `/etc/systemd/system/pando-volume.service` | the Docker volume plugin, off until enabled |
| `/etc/pando/stores/<store>.env` | one store of `pando-serve@<store>`, mode 0600: `PANDO_REMOTE`, the store's credentials as in `pando.env`, and `PANDO_ARGS` |
| `/etc/pando/volume.env` | `PANDO_VOLUME_ARGS` for the flags of `pando volume-plugin`, such as `--frontend` |
| `/var/cache/pando-serve/<store>/`, `/var/lib/pando-volume/` | the cache of `pando-serve@<store>`, and the volume plugin's records, branch state and mounts |

Credentials go in the env file, never in `PANDO_ARGS` or `PANDO_ATTACH_ARGS`: those end up on
the command line. Quote a value that holds spaces: `PANDO_ATTACH_ARGS="--state /data/state --dm b1"`.

## Lifecycle

**Attach.** Write `/etc/pando/attach/<name>.env`, then run
`systemctl enable --now pando-attach@<name>`. The unit is `Type=notify`: it is started once the
device serves. A mount of the device orders itself with `After=pando-attach@<name>.service` and
`Wants=` it, never `Requires=` or `BindsTo=`, because those would unmount the file system on
every restart of the daemon.

**Detach.** Unmount, then run `pando detach --device /dev/ublkbN` (with `--dm` if there is one).
The daemon publishes the branch and exits 0, and the unit stops without a restart. Then run
`systemctl disable pando-attach@<name>` and remove the env file, so a reboot does not attach the
branch again.

**Drain (SIGTERM or SIGINT).** The daemon stops serving control requests and publishes what
the branch holds, snapshotting a handed-off image first, while the device keeps serving. It waits
at most `--drain-wait` (60 s) for the store to hold every write acknowledged before the signal.
A second signal, a failed upload or the deadline ends the wait early. Either way the daemon then
commits every write acknowledged so far durably on this host. It exits with status 75 and leaves
the device in place: the kernel holds its I/O until the next daemon takes over, so a mounted file
system waits rather than fails. If even the local commit fails, it exits with status 1, and the
next daemon replays the journal. A signal that comes before the device serves ends the daemon at
once, as a crash would. `systemctl stop` alone leaves the device waiting; `detach` is what ends a
branch.

**Upgrade.** Run `install.sh --restart <version>`. It switches `/usr/local/bin/pando` to the
new release in one rename, so commands started from then on run the new binary while running
daemons keep theirs. It then restarts each running `pando-attach@` unit in turn: the old daemon
drains, and the new binary takes the device over with `--recover=auto`. I/O pauses for the drain
and the takeover; a mounted file system waits rather than fails. Without `--restart`, each daemon
moves to the new binary at its next restart. To roll back, run `install.sh --restart` with the
earlier version: it is still in `/usr/local/lib/pando` and is not fetched again. Remove a
release's directory once no daemon runs it (`ls -l /proc/*/exe | grep /usr/local/lib/pando`).

**Crash.** systemd starts a new daemon at once, and `--recover=auto` takes the device over with
the requests in flight. The new daemon replays the journal of acknowledged writes, so none is
lost. The same happens when something other than systemd sends SIGTERM (status 75 forces a
restart).

**Reboot.** At shutdown, systemd unmounts the file systems over the device first, which flushes
them, and then stops the unit, which drains it. At boot the enabled unit starts again and finds
no device, so `--recover=auto` adds a new one. It serves the branch from what the host kept:
the state and journal under `--state`, and after a handoff the image, which holds every write
since the handoff. Writes the store had not received are published once the branch opens.
The file systems are mounted again after the unit starts. For Docker volumes, Docker stops
before `pando-volume`, which releases each volume no container mounts, and `pando-serve@` stops
after it (see [Restarts](#docker-volumes)).

A power loss or kernel panic skips the drain. Writes the host made durable survive, which
covers every write acknowledged before a flush (FLUSH or FUA), as on a disk with a volatile
write cache. Writes after the last flush may be lost.

**Store outage.** While the store does not answer, the device serves what the host holds: reads
of chunks it has fetched, most writes, and flushes, which are durable on the host. A read or
write that needs the store fails with EIO after `--store-wait` (30 s) instead of hanging, so no
process waits in D state. A write needs it when it covers part of a chunk the host has not
fetched, or lands in a region of the branch's index the host has not read. The fetch goes on,
and a retry once the store answers finds it done. With `--log strict`, a flush the log does not
take within the wait fails the same way. Uploads retry with a backoff that grows to 30 s between
tries. Once they fall 60 s behind the flushes, the daemon logs it and sets its systemd status to
`degraded`; it logs again when they catch up. `pando status` reports the same for every branch
attached on the host (or one, with `--device` or `--fuse`), one tab-separated line each: the
device or mount, the branch, the upload lag, and `serving`, `lagging`, `disk-full` or
`uploads-stopped`. Until then the writes are on this host only, as
in [a host that never comes back](#a-host-that-never-comes-back). A `detach` during an outage
exits with status 75 after `--publish-wait`, with the device stopped and the daemon still
publishing; run `detach` again to wait for it.

**Full disk.** The cache directory keeps a 128 MiB file, `reserve`, that holds room for
commits. When a write finds the disk of the cache or the state full, the daemon removes the
reserve, logs that the disk is full and sets its systemd status to `degraded`. From then on
writes and discards fail at once with ENOSPC and change nothing, while reads and flushes go on:
a flush commits into the reserve's room, so every write acknowledged before it stays durable.
A file system on the device usually turns read-only at the first failed write of its own
journal; unmount it, and mount it again once there is room. Once the disk has 256 MiB free, the
daemon allocates the reserve again, logs that the disk has room and takes writes; until then a
`detach` still publishes. The reserve covers the cache's file system only: keep `--state` on
the same one. Reads of chunks this host has not fetched fail with EIO while the disk is full,
since the cache cannot keep them.

**Cache budget.** Every chunk this host fetches or writes stays in the cache's object log while
a branch on the host still reads it, so without a limit the log grows to the data its branches
have touched. `--cache-budget SIZE` (a global flag, such as `--cache-budget 200G` in
`PANDO_ARGS`) limits the disk it takes. Each sweep keeps what was fetched or written since the
last one began, then the tree nodes, then the chunks read most recently, and drops the rest,
which the next read of them fetches from the store again. A sweep runs whenever the log nears
the budget, and leaves it within seven eighths of it. Once the log is a quarter past the budget,
fetches wait for the sweep under way. A fetch waits for one sweep at most, and each sweep keeps
what was fetched since the last one began, so under heavy reads the log still passes the budget
by what the host fetches while one sweep runs. A read that misses fetches the whole frame its chunk is in,
up to 1 MiB, so while the chunks a host reads far outgrow the budget, most reads miss and the
disk's write rate bounds them. Writes not uploaded yet
always stay, so the log passes the budget while uploads fall behind, and so do the writes a
branch had not uploaded when it was attached, until its next attach. The journal, the state and
the 128 MiB reserve come on top of the budget; leave room for them, and for writes during an
outage, on the cache's disk.

## Docker volumes

Two kinds of units give Docker volumes backed by branches, so that any user who may use Docker
gets a branch as a volume, with no root and no privileged container:

- `pando-serve@<store>.service` runs `pando serve` for one store, on
  `/run/pando/serve/<store>.sock`. It holds the store's connections, its cache and the attaches.
- `pando-volume.service` runs `pando volume-plugin`, a Docker volume plugin named `pando`.
  Docker, which runs as root, asks the plugin; the plugin runs `pando` commands on the
  `pando serve` of the volume's store, as any client would, and makes and mounts the ext4 file
  systems.

Set them up once, as root:

```bash
(umask 077 && printf '%s\n' 'PANDO_REMOTE=s3://pando-eu' 'S3_BUCKET=…' 'S3_ENDPOINT=…' 'S3_REGION=…' \
  'S3_ACCESS_KEY_ID=…' 'S3_SECRET_ACCESS_KEY=…' >/etc/pando/stores/pando-eu.env)
```

```bash
systemctl enable --now pando-serve@pando-eu.service pando-volume.service
```

Each file in `/etc/pando/stores` is one store, named after the file. It holds `PANDO_REMOTE`,
the store's credentials as in `pando.env`, and `PANDO_ARGS` for global flags such as
`--cache-budget`; nothing from `pando.env` applies. Give each store its own unit; a new store
needs no restart of the plugin.

**Volumes.** `docker volume create -d pando -o store=pando-eu NAME` names a branch: `NAME`, or
the one `-o branch=` gives. If the store holds no such branch, one option says where it starts:
`-o from=BRANCH` copies a branch, `-o checkpoint=NAME` a checkpoint, and `-o size=10G` makes an
empty one, with an ext4 file system made at its first mount. Without one, the branch must be in
the store already, and must hold an ext4 file system. Names are letters, digits, `_`, `.` and
`-`. A second `create` with the same name changes nothing. `docker volume inspect` shows the
store, the branch, and the device while the volume is attached.

**Mount and unmount.** The first container that mounts a volume attaches its branch and mounts
it under `/var/lib/pando-volume/mnt`. When the last one lets go, the plugin syncs its file
system, and 30 s later (`--release-after`; `0` for at once), unless a container mounted it
meanwhile, unmounts it and detaches it, which publishes the branch. Docker mounts a container's
volumes for short calls too, as for each `docker cp` into it, so a mount in that time joins the
attach at once. A mount that waits for a checkpoint or a publish of
the same volume stops when Docker stops waiting for it, and a mount that ends after that is
undone, so a timed-out mount leaves no mount behind. `docker volume rm` never waits for a
publish of another call: while one runs, Docker reports the volume in use, so a retry finishes
the remove. Docker removes only a volume no container refers to, so the remove itself unmounts
and publishes a volume that is still attached, as one in its 30 s, or still recorded as
mounted, and then removes it; if that takes longer than 50 s, Docker reports the volume in use,
and so does each retry while the release goes on in the background, for at most 5 min a try; a
retry once it ends goes on with the remove. The remove deletes
the branch from the store when the plugin made it, from `from`, `checkpoint` or `size`; a
branch the store held before the volume stays, as do checkpoints. `docker volume inspect` shows
which in `remove_deletes_branch`.

**Checkpoints.** `pando volume checkpoint VOLUME NAME` checkpoints a volume, mounted or not, and
`pando volume delete-checkpoint --store STORE NAME` and `pando volume checkpoints --store STORE`
manage them; see [cli.md](cli.md#volume). They ask the plugin on its control socket,
`/run/pando-volume/control.sock`, which root and the group `docker` may use, so the user that
runs containers needs no sudo for them either. `--control-group` names another group.

**Restarts.** The attaches live in `pando serve`, so a restart of the plugin leaves every
mounted volume as it is. A stop releases each volume in its 30 s after the last unmount, all at
once, so at shutdown, where Docker stops first and `pando-serve@` last, every volume is
published before its `pando serve` drains. A crash or kill of the plugin leaves such a volume
attached, and the next plugin starts its 30 s again. A restart of `pando-serve@<store>` drains
its attaches and leaves their devices, as an [upgrade](#lifecycle) does; the plugin checks each
mounted volume every 2 s and attaches it again with `--recover=auto`, which takes the device
over, or the FUSE mount (see Frontends), so the containers on it wait rather than fail. A crash
of either is the same. `install.sh --restart` restarts both.
After a reboot, the units and Docker start again; a volume a container still mounts attaches
again at the next mount, and one that held writes the store did not is attached and published
at the plugin's start; while that fails the plugin tries again after 1 min, then twice as long
each time up to 1 h, logging each try, and a mount or remove of the volume may go on meanwhile.
Each volume's record in `/var/lib/pando-volume/volumes` is written before each step that
changes the host, so a crash at any point leaves a record the next plugin can finish from. A
stop of the plugin waits at most 30 s for Docker's and `pando volume`'s calls under way, then
waits for the publishes and detaches, its own among them, until 4 min after the signal, within
the unit's 5 min `TimeoutStopSec`; a recovery waiting to try again ends at once. What is left
then, the next start finishes. A watch whose attach keeps failing waits twice as long
after each failure, up to 1 min, and logs the first failure, a different one, and the count
each time it doubles.

A ublk device left added but never started, as when `pando-serve@<store>` stops while it
attaches a volume, or stopped but not deleted, as when a detach is cut off, serves no I/O and
holds no write. `attach --recover=auto` deletes it and attaches the branch afresh, once the
device is at least 30 s old and no process holds `/dev/ublkcN`; until then it fails with
`in-use` and the plugin tries again. `pando detach --device /dev/ublkbN` deletes such
a device too.

**Frontends.** The plugin uses a ublk device per volume, numbered from 4096 (`--first-device`)
so that `pando-attach@` units keep the lower numbers. A volume whose device is gone, as a new
one or after a reboot, moves on to the next free number when another process adds its device
first. A device of a volume left attached that is still there is taken for the volume's own,
so plugins that share one kernel, as OrbStack machines or containers on one host do, each need
a `--first-device` range of their own. On a host without ublk it serves each volume from a
file in a FUSE mount through a loop device (`--frontend fuse`). A FUSE mount ends
when nothing holds its connection, so `pando serve` hands each one to systemd's file descriptor
store (`FileDescriptorStoreMax=` in `pando-serve@.service`). systemd gives the connections to the
next `pando serve`, whose `attach --fuse --recover=auto` serves the mount again; the kernel
sends it the requests the last daemon read and left unanswered, which needs Linux 6.9 or later.
On an older kernel those requests never end, so stop the containers on FUSE volumes before a
restart of `pando-serve@<store>` there. A new `pando serve` closes each kept connection whose
mount is gone, as after an unmount while no daemon ran, so systemd keeps only connections an
attach can take over.

## A host that never comes back

The store holds the branch as of its last upload. Before a handoff the daemon uploads within
about 2 s of each flush; after a handoff it uploads each snapshot, taken every `--snapshot` (15 s)
or after `--snapshot-bytes` (64 MiB) of writes. Writes made since then are on the lost host only:
in its journal, or in its image after a handoff. They are lost with it.

Attaching the branch on another host opens it at the last published root and takes a new writer
generation, which fences the lost host if it ever returns: its uploads fail, and it cannot change
the branch.

Nothing reports how many writes were lost yet. The ref records only what was published, and the
upload lag of each branch is not exported. Until it is, the bound above is the only figure.

## GC

`pando gc` marks every segment a branch or a checkpoint reaches and reports the rest: what it
would delete (`dead`), what it keeps because a current writer may still publish it or because
it is younger than `--keep-young`, and what a branch reached again between its two marks
(`revived`). `--delete` deletes what it reports dead, with the change lists no branch reads and
the write logs of deleted branches. Run it from one host per store.

**Versioning.** `gc --delete` refuses a store whose bucket keeps no earlier versions of what is
replaced or deleted, so that a wrong delete can be undone. It finds out from an empty object,
`versions`, at the store's root: it puts one unless one with a version ID is already there, so
it needs write access. `--unversioned` deletes anyway, for a store such as R2
that has no versioning. Turn versioning on, and let earlier versions expire after 14 days:

```bash
aws s3api put-bucket-versioning --bucket BUCKET --versioning-configuration Status=Enabled
```

```bash
aws s3api put-bucket-lifecycle-configuration --bucket BUCKET --lifecycle-configuration '{"Rules": [{"ID": "pando-earlier-versions", "Status": "Enabled", "Filter": {"Prefix": ""}, "NoncurrentVersionExpiration": {"NoncurrentDays": 14}, "Expiration": {"ExpiredObjectDeleteMarker": true}, "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1}}]}'
```

With MinIO, `mc version enable ALIAS/BUCKET`. A deleted segment stays in the bucket, and is
billed, for those 14 days; each publish of a branch keeps the ref it replaced for as long.

**Schedule.** Each store gets its own GC, on one host: `pando-gc@<store>.service` runs `pando
gc` with the settings of `pando.env`, then those of `/etc/pando/gc/<store>.env`, and a cache
of its own, `/var/cache/pando-gc/<store>`. `pando-gc@<store>.timer` runs it once a day. For a
store per org, name each instance after the org, and give its env file the org's prefix and
credentials:

```bash
(umask 077 && printf '%s\n' 'PANDO_GC_ARGS="--remote s3://org_2x7f"' 'S3_CREDENTIALS=file' \
  'S3_CREDENTIALS_FILE=/run/pando/org_2x7f.json' >/etc/pando/gc/org_2x7f.env)
```

```bash
systemctl enable --now pando-gc@org_2x7f.timer
```

A host with one store can leave the env file empty, so the store is the one `pando.env` names.
A later `--remote` wins over one in `PANDO_ARGS`. The report is one line in the journal,
`journalctl -u pando-gc@org_2x7f`, and with `--json` in `PANDO_GC_ARGS` it is the `gc` event of
[cli.md](cli.md), one JSON line with each count, for telemetry. The unit only reports until the
store's env file adds `--delete` to `PANDO_GC_ARGS`. Add it once the reports have matched
what you expect for two weeks: `dead` grows with the branches and checkpoints deleted and the
writes replaced, and `revived` stays near zero. A `revived` that grows means branch copies
come close to the `--validate` delay.

**Restoring from a version.** A delete on a versioned bucket only puts a delete marker in front
of the object; deleting the marker brings the object back. To bring back everything deleted
under a store's prefix since a time, such as a segment a branch fails to read
(`segments/<id>.idx: not found`), or a branch `pando delete` removed with its write log:

```bash
aws s3api list-object-versions --bucket BUCKET --prefix PREFIX/ --output text \
  --query "DeleteMarkers[?IsLatest && LastModified>='2026-11-20T09:00:00Z'].[Key,VersionId]" |
  while read -r key version; do aws s3api delete-object --bucket BUCKET --key "$key" --version-id "$version"; done
```

A ref a wrong write replaced comes back by copying its earlier version over it, with the branch
detached everywhere: list the versions of `PREFIX/refs/<name>`, then

```bash
aws s3api copy-object --bucket BUCKET --key PREFIX/refs/NAME --copy-source "BUCKET/PREFIX/refs/NAME?versionId=VERSION"
```

If GC ran since the ref was replaced, also bring back the segments it deleted since then, as
above. `tests/kernel/gc.sh` deletes a branch, lets GC delete its segments, deletes the delete
markers and reads the branch back whole.
