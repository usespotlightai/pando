#!/usr/bin/env bash
# The contract docs/cli.md gives Spotlight, on a real device: `check-host --json` finds ublk,
# `refs --json BRANCH` reports that one ref, or nothing for a branch the store lacks,
# `attach --json` prints its "attached" line once the device serves, `status --json` reports
# the branch, a takeover or a new attach of the live device and a detach of a mounted device
# exit with 3 (in use) and an "error" line, and a detach prints "detached" while the attach prints
# "published" and exits 0. A device added but never started, as a `pando serve` stopped while it
# attaches leaves one, is in use while a process holds it or while it is younger than 30 s; then
# `attach --recover=auto` deletes it and attaches the branch afresh. A detach whose device node
# comes late stops the device. ublk id 80.
TEST=cli
# shellcheck source=SCRIPTDIR/lib.sh
source "$(dirname "$0")/lib.sh"
W=/data/$TEST
A=/dev/ublkb80
MNT=$W/mnt
HERE=$(dirname "$0")
pid=
holder=
# drop_node: removes $A once its device is gone, since devtmpfs leaves a node it did not make.
drop_node() {
	for _ in $(seq 100); do
		[[ -e /sys/block/${A#/dev/} ]] || break
		sleep 0.1
	done
	[[ -e /sys/block/${A#/dev/} ]] || rm -f "$A"
}
stopall() {
	[[ -n $holder ]] && kill "$holder" 2>/dev/null
	mountpoint -q "$MNT" && umount -l "$MNT"
	timeout 60 "$PANDO" detach --device "$A" --force >/dev/null 2>&1
	[[ -n $pid ]] && {
		exited "$pid" 60 || kill -9 "$pid" 2>/dev/null
		wait "$pid" 2>/dev/null
	}
	pid=
	drop_node
}
trap 'stopall; rm -rf "$W"' EXIT
rm -rf "$W"
mkdir -p "$W" "$MNT"
: >"$R/$TEST.log"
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

# has <file> <text>...: whether one line of the file holds every text.
has() {
	local f=$1
	shift
	awk -v n=$# 'BEGIN { for (i = 2; i <= ARGC; i++) want[i - 1] = ARGV[i]; ARGC = 2 }
		{ m = 0; for (i = 1; i <= n; i++) if (index($0, want[i])) m++; if (m == n) found = 1 }
		END { exit !found }' "$f" "$@"
}

# expect <what> <code> <file> <text>...: the last command exited with code and printed a line
# with every text.
expect() {
	local what=$1 want=$2 got=$rc f=$3
	shift 3
	if [[ $got != "$want" ]]; then
		check "$what" "exit $got, not $want: $(tail -2 "$f" | tr '\n' ' ' || true)"
	elif ! has "$f" "$@"; then
		check "$what" "no line with $*: $(tail -2 "$f" | tr '\n' ' ' || true)"
	else
		check "$what" ok
	fi
}

pando "$W/c" --json check-host >"$W/host.json" 2>>"$W/err.log"
rc=$?
expect "check-host finds ublk" 0 "$W/host.json" '"event":"host"' '"ublk":true'

pando "$W/c" --json init c $((64 << 20)) >"$W/init.json" 2>>"$W/err.log"
rc=$?
expect "init reports the branch" 0 "$W/init.json" '"event":"created"' '"branch":"c"'

pando "$W/c" --json refs c >"$W/ref.json" 2>>"$W/err.log"
rc=$?
expect "refs of one branch reports its ref" 0 "$W/ref.json" '"event":"ref"' '"branch":"c"'
pando "$W/c" --json refs nosuch >"$W/noref.json" 2>>"$W/err.log"
rc=$?
if [[ $rc != 0 || -s $W/noref.json ]]; then
	check "refs of an absent branch lists nothing" "exit $rc: $(cat "$W/noref.json" || true)"
else
	check "refs of an absent branch lists nothing" ok
fi

"$PANDO" --json --remote "s3://$TEST-$RUN" --cache "$W/c" attach c --device "$A" --state "$W/state" \
	--record false >"$W/attach.json" 2>"$W/attach.log" &
pid=$!
ready=
for _ in $(seq 1200); do
	if has "$W/attach.json" '"event":"attached"'; then
		ready=1
		break
	fi
	sleep 0.05
done
if [[ -n $ready ]] && usable "$A"; then
	rc=0
	expect "attach reports the device once it serves" 0 "$W/attach.json" '"event":"attached"' \
		"\"device\":\"$A\"" '"branch":"c"' '"generation":1'
else
	check "attach reports the device once it serves" "$(tail -2 "$W/attach.log" | tr '\n' ' ' || true)"
	exit 1
fi

pando "$W/c2" --json attach c --device "$A" --state "$W/state2" --recover >"$W/again.json" 2>>"$W/err.log"
rc=$?
expect "a takeover of a live daemon is in use" 3 "$W/again.json" '"event":"error"' '"kind":"in-use"'
pando "$W/c3" --json attach c --device "$A" --state "$W/state3" >"$W/taken.json" 2>>"$W/err.log"
rc=$?
expect "a new attach of a device that is there is in use" 3 "$W/taken.json" '"event":"error"' \
	'"kind":"in-use"' "$A is there already"

mkfs.ext4 -q "$A" && mount "$A" "$MNT" && head -c $((4 << 20)) /dev/urandom >"$MNT/f" && sync
"$PANDO" --json status --device "$A" >"$W/status.json" 2>>"$W/err.log"
rc=$?
expect "status reports the branch" 0 "$W/status.json" '"event":"status"' "\"device\":\"$A\"" \
	'"branch":"c"' '"generation":1' '"unuploaded_bytes":'

"$PANDO" --json detach --device "$A" >"$W/busy.json" 2>>"$W/err.log"
rc=$?
expect "a detach of a mounted device is in use" 3 "$W/busy.json" '"event":"error"' '"kind":"in-use"'

umount "$MNT"
"$PANDO" --json detach --device "$A" >"$W/detach.json" 2>>"$W/err.log"
rc=$?
expect "detach reports the device" 0 "$W/detach.json" '"event":"detached"' "\"device\":\"$A\""

if exited "$pid" 300; then
	wait "$pid"
	rc=$?
	expect "attach publishes and exits 0" 0 "$W/attach.json" '"event":"published"' '"branch":"c"'
else
	check "attach publishes and exits 0" "still running"
fi
pid=

# recover_auto <name>: runs `attach --recover=auto` of branch c on $A into $W/<name>.json and
# .log, and sets rc to its exit status once it exits, or to 0 once the device serves.
recover_auto() {
	"$PANDO" --json --remote "s3://$TEST-$RUN" --cache "$W/c" attach c --device "$A" --state "$W/state" \
		--record false --recover=auto >"$W/$1.json" 2>"$W/$1.log" &
	pid=$!
	rc=
	for _ in $(seq 1200); do
		if has "$W/$1.json" '"event":"attached"'; then
			rc=0
			return
		fi
		if ! kill -0 "$pid" 2>/dev/null; then
			wait "$pid"
			rc=$?
			pid=
			return
		fi
		sleep 0.05
	done
	rc="timeout"
}

C=/dev/ublkc${A#/dev/ublkb}
if ! command -v cc >/dev/null || ! grep -qs UBLK_U_CMD_ADD_DEV /usr/include/linux/ublk_cmd.h; then
	say "a device no daemon started: skipped, no cc or no ublk headers with UBLK_U_CMD_ADD_DEV"
elif cc -O2 -o "$W/ublk-add" "$HERE/ublk-add.c" 2>"$W/cc.log" && "$W/ublk-add" "${A#/dev/ublkb}" 2>>"$W/cc.log"; then
	recover_auto young
	expect "a device added moments ago is in use" 3 "$W/young.json" '"kind":"in-use"' 'has not started'
	touch -m -d '-1 min' "$C"
	sleep 600 9<>"$C" &
	holder=$!
	sleep 0.5
	recover_auto held
	expect "a device a process holds is in use" 3 "$W/held.json" '"kind":"in-use"' 'a process holds'
	kill "$holder"
	wait "$holder" 2>/dev/null
	holder=
	recover_auto stale
	if [[ $rc = 0 ]] && usable "$A"; then
		expect "a device no daemon started is deleted and the branch attached afresh" 0 "$W/stale.json" \
			'"event":"attached"' '"recovered":false'
		if grep -q "deleted the stopped device" "$W/stale.log"; then
			check "the attach says it deleted the device" ok
		else
			check "the attach says it deleted the device" "$(tail -2 "$W/stale.log" | tr '\n' ' ' || true)"
		fi
		# A node that appears only after the device serves, as on a /dev that a container
		# fills: the detach stops the live device once the node is there, and never takes it
		# for one stopped already, whose publish it would wait for in vain.
		devt=$(cat "/sys/block/${A#/dev/}/dev")
		rm -f "$A"
		"$PANDO" --json detach --device "$A" --publish-wait 30s >"$W/detach2.json" 2>>"$W/err.log" &
		detacher=$!
		sleep 1
		mknod "$A" b "${devt%:*}" "${devt#*:}"
		wait "$detacher"
		rc=$?
		expect "a detach whose device node comes late stops the device" 0 "$W/detach2.json" \
			'"event":"detached"'
		exited "$pid" 300 && wait "$pid"
		pid=
		drop_node
	else
		check "a device no daemon started is deleted and the branch attached afresh" \
			"exit $rc: $(tail -2 "$W/stale.log" | tr '\n' ' ' || true)"
	fi
else
	check "add a device and leave it unstarted" "$(tr '\n' ' ' <"$W/cc.log" || true)"
fi

if [[ $fails != 0 ]]; then
	for f in "$W"/*.json "$W"/*.log; do [[ -f $f ]] && cp "$f" "$R/$TEST.$(basename "$f")"; done
fi
if [[ $fails = 0 ]]; then say "RESULT pass"; else say "RESULT FAIL ($fails checks)"; fi
[[ $fails = 0 ]]
