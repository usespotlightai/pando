#!/usr/bin/env bash
# Docker's volume plugin, `pando volume-plugin`, with a Docker daemon of its own in this
# container and a `pando serve` for the store, which runs the plugin's commands and holds the
# attaches. A user in the docker group, not root, does every step through `docker` and
# `pando volume`, as Spotlight's host does: creates a volume with `docker volume create -d pando`,
# writes to it from a container, checkpoints it while it is mounted, writes more, removes it, and
# opens a new volume from the checkpoint, which holds the files from before the checkpoint and
# none from after. A SIGTERM and then a SIGKILL of the plugin, and then of `pando serve`, while
# a container writes leave the container's mount working: the attaches stay with `pando serve`,
# and after its restart the plugin attaches each volume again, which takes the ublk device over,
# or the FUSE mount whose connection fd_store.py, standing in for systemd, kept. A user outside
# the docker group cannot use the control socket. Runs once per frontend in FRONTENDS
# (ublk fuse). Removing a volume deletes the branch the plugin made, and keeps one it adopted.
# A FUSE mount unmounted while no `pando serve` runs leaves no connection kept: the next one
# closes it. ublk ids from 90.
TEST=volume
# shellcheck source=SCRIPTDIR/lib.sh
source "$(dirname "$0")/lib.sh"
W=/data/$TEST
FRONTENDS=${FRONTENDS:-ublk fuse}
DOCKER_SOCK=/run/docker.sock
plugin=
supervisor=
served=
dockerd=
fails=0

check() {
	local what=$1 got=$2
	case $got in
	ok*) say "$what: $got" ;;
	*)
		say "$what: FAILED: $got"
		fails=$((fails + 1))
		;;
	esac
}

# passes <what> <cmd...>: the check passes when the command succeeds.
passes() {
	local what=$1 out
	shift
	if out=$("$@" 2>&1); then check "$what" ok; else check "$what" "$out"; fi
}

# refused <what> <cmd...>: the check passes when the command fails.
refused() {
	local what=$1 out
	shift
	if out=$("$@" 2>&1); then check "$what" "it did not fail: $out"; else check "$what" ok; fi
}

# prints <what> <text> <cmd...>: the check passes when the command succeeds and prints the text.
prints() {
	local what=$1 want=$2 out
	shift 2
	if out=$("$@" 2>&1) && grep -qF -- "$want" <<<"$out"; then check "$what" ok; else check "$what" "$out"; fi
}

# as_user <cmd...>: runs a command as `spot`, a user in the docker group.
as_user() {
	setpriv --reuid=spot --regid=spot --init-groups --reset-env env PATH=/usr/bin:/bin \
		DOCKER_HOST=unix://$DOCKER_SOCK "$@"
}

# in_container <name> <sh script>: runs a script in a running container as the docker user.
in_container() { as_user docker exec "$1" sh -c "$2"; }

# start_serve: runs `pando serve` under fd_store.py, which runs it again whenever it exits.
start_serve() {
	python3 "$(dirname "$0")/fd_store.py" "$W/serve.pid" \
		"$PANDO" --remote "s3://$TEST-$RUN" --cache "$W/cache" serve --socket "$W/serve/t.sock" >>"$W/serve.log" 2>&1 &
	supervisor=$!
	serve_up
}

# serve_up [old pid]: waits until a `pando serve` other than the old one answers, and sets
# served to its pid.
serve_up() {
	for _ in $(seq 600); do
		kill -0 "$supervisor" 2>/dev/null || return 1
		served=$(cat "$W/serve.pid" 2>/dev/null)
		if [[ -n $served && $served != "${1:-}" ]] &&
			"$PANDO" --socket "$W/serve/t.sock" refs >/dev/null 2>&1; then
			return 0
		fi
		sleep 0.2
	done
	return 1
}

stop_serve() {
	[[ -n $supervisor ]] || return 0
	kill -TERM "$supervisor" 2>/dev/null
	exited "$supervisor" 120 || kill -9 "$supervisor" "$served" 2>/dev/null
	wait "$supervisor" 2>/dev/null
	supervisor=
	served=
}

start_plugin() {
	"$PANDO" volume-plugin --frontend "$1" --serve "$W/serve" --root "$W/root" \
		--first-device 90 >>"$W/plugin.log" 2>&1 &
	plugin=$!
	for _ in $(seq 600); do
		[[ -S /run/docker/plugins/pando.sock && -S /run/pando-volume/control.sock ]] && return 0
		kill -0 "$plugin" 2>/dev/null || return 1
		sleep 0.05
	done
	return 1
}

stop_plugin() {
	[[ -n $plugin ]] || return 0
	kill -TERM "$plugin" 2>/dev/null
	exited "$plugin" 120 || kill -9 "$plugin" 2>/dev/null
	wait "$plugin" 2>/dev/null
	plugin=
}

cleanup() {
	if [[ -n $dockerd ]]; then
		docker -H unix://$DOCKER_SOCK rm -f c1 c2 >/dev/null 2>&1
		for v in $(docker -H unix://$DOCKER_SOCK volume ls -q 2>/dev/null); do
			docker -H unix://$DOCKER_SOCK volume rm -f "$v" >/dev/null 2>&1
		done
	fi
	stop_plugin
	stop_serve
	if [[ -n $dockerd ]]; then
		kill "$dockerd" 2>/dev/null
		exited "$dockerd" 60 || kill -9 "$dockerd" 2>/dev/null
	fi
	pkill -x containerd 2>/dev/null
	grep -o " $W/[^ ]*" /proc/self/mountinfo | sort -r | xargs -r -n1 umount -l 2>/dev/null
	for id in $(seq 90 99); do
		[[ -e /dev/ublkc$id ]] && timeout 60 "$PANDO" detach --device "/dev/ublkb$id" --force >/dev/null 2>&1
	done
	for f in "$W"/*.log; do [[ -f $f ]] && cp "$f" "$R/$TEST.$(basename "$f")"; done
	rm -rf "$W"
}
trap cleanup EXIT
rm -rf "$W"
mkdir -p "$W/serve" "$W/img/bin"
: >"$R/$TEST.log"

# A Docker daemon of this container's own, with a cgroup it may split, no network, and an image
# of busybox made here, so nothing is pulled.
if [[ -f /sys/fs/cgroup/cgroup.controllers ]]; then
	mkdir -p /sys/fs/cgroup/init
	xargs -rn1 </sys/fs/cgroup/cgroup.procs >/sys/fs/cgroup/init/cgroup.procs 2>/dev/null || true
	sed -e 's/ / +/g' -e 's/^/+/' </sys/fs/cgroup/cgroup.controllers >/sys/fs/cgroup/cgroup.subtree_control 2>/dev/null || true
fi
dockerd --host unix://$DOCKER_SOCK --group docker --data-root "$W/docker" --exec-root "$W/exec" \
	--pidfile "$W/dockerd.pid" --storage-driver vfs --iptables=false --ip6tables=false --bridge=none \
	>"$W/dockerd.log" 2>&1 &
dockerd=$!
up=
for _ in $(seq 600); do
	if docker -H unix://$DOCKER_SOCK info >/dev/null 2>&1; then
		up=1
		break
	fi
	sleep 0.1
done
[[ -n $up ]] || {
	check "dockerd starts" "$(tail -3 "$W/dockerd.log" | tr '\n' ' ' || true)"
	exit 1
}
cp /bin/busybox "$W/img/bin/busybox"
for c in sh sleep head cat sha256sum sync test rm ls dd; do ln -s busybox "$W/img/bin/$c"; done
tar -C "$W/img" -c . | docker -H unix://$DOCKER_SOCK import - pando-busybox >/dev/null
id spot >/dev/null 2>&1 || useradd -m -G docker spot
id outsider >/dev/null 2>&1 || useradd -m outsider

export SSL_CERT_FILE
if ! start_serve; then
	check "pando serve starts" "$(tail -3 "$W/serve.log" | tr '\n' ' ' || true)"
	exit 1
fi

run_c() { as_user docker run -d --network none --name "$1" -v "$2":/w pando-busybox sleep 3600 >/dev/null; }

for fe in $FRONTENDS; do
	say "-- frontend $fe"
	if [[ $fe = ublk && ! -e /dev/ublk-control ]]; then
		check "ublk" "no /dev/ublk-control"
		continue
	fi
	if ! start_plugin "$fe"; then
		check "the plugin starts" "$(tail -3 "$W/plugin.log" | tr '\n' ' ' || true)"
		break
	fi
	v1=a-$fe v2=b-$fe snap=snap-$fe-$RUN

	passes "a docker user creates an empty volume" as_user docker volume create -d pando -o store=t -o size=256M "$v1"
	passes "create again is a no-op" as_user docker volume create -d pando -o store=t -o size=256M "$v1"
	refused "a store with no settings is refused" as_user docker volume create -d pando -o store=nope -o size=1M bad
	prints "inspect shows the store and branch" "t $v1" \
		as_user docker volume inspect -f '{{index .Status "store"}} {{index .Status "branch"}}' "$v1"

	run_c c1 "$v1"
	passes "a container writes to the volume" in_container c1 'head -c 8388608 /dev/urandom >/w/f && sha256sum /w/f >/w/f.sum && sync'
	sum=$(in_container c1 'cat /w/f.sum')
	prints "a docker user checkpoints the mounted volume" "\"volume\":\"$v1\"" as_user "$PANDO" --json volume checkpoint "$v1" "$snap"
	refused "a user outside the docker group is refused" setpriv --reuid=outsider --regid=outsider --init-groups \
		"$PANDO" volume checkpoints --store t
	in_container c1 'head -c 1048576 /dev/urandom >/w/after && sync'

	in_container c1 'head -c 4194304 /dev/urandom >/w/g && sha256sum /w/g >/w/g.sum && sync'
	for sig in TERM KILL; do
		kill -"$sig" "$plugin"
		exited "$plugin" 120 || kill -9 "$plugin"
		wait "$plugin" 2>/dev/null
		plugin=
		if ! start_plugin "$fe"; then
			check "the plugin starts again after SIG$sig" "$(tail -3 "$W/plugin.log" | tr '\n' ' ' || true)"
			break
		fi
		passes "the mount works on after SIG$sig to the plugin" timeout 120 \
			docker -H unix://$DOCKER_SOCK exec c1 sh -c "head -c 1048576 /dev/urandom >/w/p$sig && sync && sha256sum -c /w/g.sum"
	done
	for sig in TERM KILL; do
		old=$served
		docker -H unix://$DOCKER_SOCK exec -d c1 sh -c "head -c 2097152 /dev/urandom >/w/w$sig && sync"
		kill -"$sig" "$old"
		exited "$old" 120 || kill -9 "$old"
		if ! serve_up "$old"; then
			check "pando serve starts again after SIG$sig" "$(tail -3 "$W/serve.log" | tr '\n' ' ' || true)"
			break
		fi
		passes "the mount works on after SIG$sig to pando serve" timeout 120 \
			docker -H unix://$DOCKER_SOCK exec c1 sh -c "head -c 1048576 /dev/urandom >/w/s$sig && sync && sha256sum -c /w/g.sum"
	done
	if [[ $fe = fuse ]]; then
		prints "systemd's stand-in kept the FUSE connection" "kept 1 as fuse-" cat "$W/serve.log"
	fi

	as_user docker rm -f c1 >/dev/null
	passes "the volume is removed once its branch is published" timeout 300 \
		sh -c "until docker -H unix://$DOCKER_SOCK volume rm $v1; do sleep 1; done"

	passes "a volume opens from the checkpoint" as_user docker volume create -d pando -o store=t -o checkpoint="$snap" "$v2"
	run_c c2 "$v2"
	got=$(in_container c2 'cat /w/f.sum; sha256sum -c /w/f.sum >/dev/null && echo same; test -e /w/after && echo after' 2>&1)
	if [[ $got = "$sum"$'\n'same ]]; then
		check "the checkpoint holds what was written before it, and nothing after" ok
	else
		check "the checkpoint holds what was written before it, and nothing after" "$got"
	fi
	as_user docker rm -f c2 >/dev/null
	passes "a volume adopts a branch the store holds" as_user docker volume create -d pando -o store=t -o branch="$v2" "c-$fe"
	passes "removing it" as_user docker volume rm "c-$fe"
	prints "keeps the branch it adopted" "\"branch\":\"$v2\"" "$PANDO" --socket "$W/serve/t.sock" --json refs
	timeout 300 sh -c "until docker -H unix://$DOCKER_SOCK volume rm $v2 >/dev/null 2>&1; do sleep 1; done"
	out=$("$PANDO" --socket "$W/serve/t.sock" --json refs 2>&1)
	if grep -qF "\"branch\":\"$v2\"" <<<"$out"; then
		check "removing a volume deletes the branch the plugin made" "$out"
	else
		check "removing a volume deletes the branch the plugin made" ok
	fi

	prints "a docker user deletes the checkpoint" '"event":"deleted-checkpoint"' \
		as_user "$PANDO" --json volume delete-checkpoint --store t "$snap"
	out=$(as_user "$PANDO" --json volume checkpoints --store t 2>&1)
	if grep -qF "$snap" <<<"$out"; then check "the deleted checkpoint is gone" "$out"; else check "the deleted checkpoint is gone" ok; fi
	left=$(docker -H unix://$DOCKER_SOCK volume ls -q -f driver=pando)
	if [[ -z $left ]]; then check "no volume is left" ok; else check "no volume is left" "$left"; fi
	stop_plugin
done

if [[ " $FRONTENDS " = *" fuse "* ]]; then
	say "-- a FUSE mount gone while pando serve is down"
	lost=lost-$RUN
	mkdir -p "$W/lost"
	passes "a branch for it" "$PANDO" --socket "$W/serve/t.sock" init "$lost" 67108864
	"$PANDO" --socket "$W/serve/t.sock" --json attach "$lost" --fuse "$W/lost" --state "$W/lost-state" \
		>"$W/lost.log" 2>&1 &
	client=$!
	passes "a FUSE attach serves" timeout 60 sh -c "until grep -q '\"event\":\"attached\"' $W/lost.log; do sleep 0.2; done"
	touch "$W/serve.pid.hold"
	old=$served
	kill -TERM "$old"
	exited "$old" 120 || kill -9 "$old"
	umount -l "$W/lost"
	rm -f "$W/serve.pid.hold"
	if serve_up "$old"; then
		name=$(grep -o 'closed the kept FUSE connection fuse-[0-9a-f]*' "$W/serve.log" | tail -1 | awk '{print $NF}')
		if [[ -n $name ]]; then
			check "the next pando serve closes the connection of a mount that is gone" ok
			prints "and asks systemd to close its copy" "closed 1 kept as $name" cat "$W/serve.log"
		else
			check "the next pando serve closes the connection of a mount that is gone" "$(tail -5 "$W/serve.log" || true)"
		fi
	else
		check "pando serve starts again" "$(tail -3 "$W/serve.log" | tr '\n' ' ' || true)"
	fi
	kill "$client" 2>/dev/null
	wait "$client" 2>/dev/null
fi

if [[ $fails = 0 ]]; then say "RESULT pass"; else say "RESULT FAIL ($fails checks)"; fi
[[ $fails = 0 ]]
