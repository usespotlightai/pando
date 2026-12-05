#!/usr/bin/env bash
# Runs a branch under the pando-attach@ unit on this host's systemd, as docs/hosts.md sets it up,
# with ext4 mounted on it, and checks every file written so far after each step:
#   install: packaging/install.sh puts release 1 from archives made by packaging/package.sh.
#   upgrade: install.sh --restart puts release 2 while a writer fsyncs files; the old daemon
#     drains, the new binary takes the device over, and the writer sees no error.
#   crash: SIGKILL to the daemon; systemd restarts it and --recover=auto takes the device over.
#   stop: systemctl stop drains and leaves the device; systemctl start takes it over.
#   detach: umount and pando detach; the unit stops for good with status 0.
#   store: the cache and state are deleted and the unit opens the branch from the store.
#   gc: pando-gc@ refuses a store with no env file, reports once on each of two stores, the
#     branch's and an empty prefix, with a cache of its own for each, deletes nothing, and its
#     timer runs once enabled for one store.
#   serve: pando-serve@ runs `pando serve` for a store from /etc/pando/stores, with a cache of
#     its own, and answers a command on its socket.
#   volume: pando-volume.service, with the FUSE frontend, makes a volume for `docker volume
#     create -d pando` on that store; a container mounts it and writes files.
#   takeover: systemd keeps the FUSE connection in the fd store of pando-serve@; a systemctl
#     restart of it while a write is in flight leaves the container's files and writes working.
#     Skipped, and only this step, on Linux before 6.9, which lacks FUSE_NOTIFY_RESEND.
#   remove: the container goes, the plugin publishes the branch, and `docker volume rm` then
#     deletes the branch the plugin made.
# It changes this host's /usr/local and /etc, so it refuses a host where pando is installed.
# Run as root with the ublk_drv module loaded. PANDO is the pando binary; RESULTS gets the log.
# The store is MinIO from the kernel test image (tests/kernel), over TLS on 127.0.0.1:9100.
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "${here}/../.." && pwd)
PANDO=$(readlink -f "${PANDO:?set PANDO to the pando binary}")
RESULTS=${RESULTS:-${PWD}/kernel-results}
W=${DATA:-/var/tmp}/pando-systemd
U=pando-attach@sd.service
VOL=sdv
CTR=pando-systemd-volume
DEV=/dev/ublkb70
MNT=${W}/mnt
mkdir -p "${RESULTS}"
LOG=${RESULTS}/systemd.log
: >"${LOG}"
writer=
pid=

say() { echo "$*" | tee -a "${LOG}"; }
fail() {
	say "FAIL: $*"
	exit 1
}

uid=$(id -u)
[[ ${uid} == 0 ]] || fail "run as root"
[[ -d /run/systemd/system ]] || fail "systemd is not running"
[[ -e /dev/ublk-control ]] || fail "no /dev/ublk-control: load ublk_drv"
units=(/etc/systemd/system/pando-attach@.service /etc/systemd/system/pando-gc@.service /etc/systemd/system/pando-gc@.timer
	/etc/systemd/system/pando-serve@.service /etc/systemd/system/pando-volume.service)
for p in /usr/local/bin/pando /usr/local/lib/pando /etc/pando "${units[@]}"; do
	[[ ! -e ${p} ]] || fail "${p} exists: this test installs pando and needs a host without it"
done

# store CMD...: runs CMD with the host's store settings, as the unit gets them.
store() {
	(
		set -a
		# shellcheck source=/dev/null
		. /etc/pando/pando.env || exit 1
		set +a
		"$@" --cache "${W}/cache"
	)
}

cleanup() {
	journalctl -u "${U}" -u "pando-gc@*" -u "pando-serve@*" -u pando-volume.service --no-pager \
		>"${RESULTS}/systemd-journal.log" 2>&1
	docker rm -f "${CTR}" >/dev/null 2>&1
	docker volume rm -f "${VOL}" >/dev/null 2>&1
	systemctl stop pando-volume.service 2>/dev/null
	[[ -n ${writer} ]] && kill "${writer}" 2>/dev/null
	mountpoint -q "${MNT}" && umount -l "${MNT}"
	systemctl stop "${U}" 2>/dev/null
	[[ -b ${DEV} ]] && store pando detach --device "${DEV}" --force >/dev/null 2>&1
	systemctl disable --now pando-gc@other.timer 2>/dev/null
	systemctl stop pando-serve@sd.service 2>/dev/null
	systemctl reset-failed "${U}" "pando-gc@*" "pando-serve@*" pando-volume.service 2>/dev/null
	grep -o " /var/lib/pando-volume/[^ ]*" /proc/self/mountinfo | sort -r | xargs -r -n1 umount -l 2>/dev/null
	docker rm -f pando-systemd-minio >/dev/null 2>&1
	rm -rf /usr/local/bin/pando /usr/local/lib/pando /etc/pando /var/cache/pando-gc /var/cache/pando-serve \
		/var/lib/pando-volume "${units[@]}"
	systemctl daemon-reload
	rm -rf "${W}"
}
trap cleanup EXIT
rm -rf "${W}"
mkdir -p "${W}/certs" "${W}/minio" "${W}/rel" "${MNT}" || fail "mkdir ${W}"

# show PROPERTY: the unit's property.
show() { systemctl show -P "$1" "${U}"; }

# active STEP: waits up to 120 s for the unit to be active with a daemon, and sets pid to it.
active() {
	local state
	for _ in $(seq 240); do
		state=$(show ActiveState)
		pid=$(show MainPID)
		[[ ${state} == active && ${pid} != 0 ]] && return
		sleep 0.5
	done
	fail "$1: ${U} is ${state}"
}

# files N: writes files f1..fN of 1 MiB from the source, each with fsync, 0.1 s apart.
files() {
	local i
	for i in $(seq "$1"); do
		[[ -e ${MNT}/f${i} ]] && continue
		dd if="${W}/src" of="${MNT}/f${i}" bs=1M skip=$((i - 1)) count=1 conv=fsync status=none || return 1
		sleep 0.1
	done
}

# check STEP: every file written so far still holds its bytes.
check() {
	local n=0 f i
	for f in "${MNT}"/f*; do
		[[ -e ${f} ]] || continue
		i=${f##*/f}
		dd if="${W}/src" of="${W}/want" bs=1M skip=$((i - 1)) count=1 status=none || fail "$1: reading the source"
		cmp -s "${f}" "${W}/want" || fail "$1: f${i} differs from what was written"
		n=$((n + 1))
	done
	[[ ${n} -gt 0 ]] || fail "$1: no files"
	say "$1: ${n} files hold their bytes"
}

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=localhost \
	-addext "subjectAltName=IP:127.0.0.1" -addext "basicConstraints=critical,CA:FALSE" \
	-keyout "${W}/certs/private.key" -out "${W}/certs/public.crt" 2>/dev/null || fail "certificate"
secret=$(openssl rand -hex 16)
if ! docker image inspect pando-kernel-tests >/dev/null 2>&1; then
	docker build -q -t pando-kernel-tests "${root}/tests/kernel" >/dev/null || fail "the kernel test image"
fi
MINIO_ROOT_USER=pando-tests MINIO_ROOT_PASSWORD=${secret} docker run -d --name pando-systemd-minio \
	--network host -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD -v "${W}/certs":/certs:ro -v "${W}/minio":/data \
	--entrypoint /usr/local/bin/minio pando-kernel-tests \
	server /data --certs-dir /certs --address 127.0.0.1:9100 --console-address 127.0.0.1:9101 >/dev/null ||
	fail "MinIO did not start"
(
	umask 077
	printf 'user = "pando-tests:%s"\n' "${secret}" >"${W}/curl.conf"
)
made=
for _ in $(seq 100); do
	if curl -fsS -K "${W}/curl.conf" --cacert "${W}/certs/public.crt" --aws-sigv4 "aws:amz:us-east-1:s3" \
		-X PUT https://127.0.0.1:9100/pando >/dev/null 2>&1; then
		made=1
		break
	fi
	sleep 0.2
done
[[ -n ${made} ]] || fail "MinIO made no bucket"

arch=$(uname -m)
for v in 0.0.0-test.1 0.0.0-test.2; do
	"${root}/packaging/package.sh" "${v}" "${arch}" "${PANDO}" "${W}/rel" >/dev/null || fail "package ${v}"
done
(cd "${W}/rel" && sha256sum -- *.tar.gz >SHA256SUMS) || fail "SHA256SUMS"

"${root}/packaging/install.sh" --from "${W}/rel" 0.0.0-test.1 >>"${LOG}" 2>&1 || fail "install: install.sh failed"
link=$(readlink /usr/local/bin/pando)
[[ ${link} == /usr/local/lib/pando/0.0.0-test.1/pando ]] || fail "install: /usr/local/bin/pando is ${link}"
(
	umask 077
	cat >/etc/pando/pando.env <<EOF
S3_BUCKET=pando
S3_ENDPOINT=https://127.0.0.1:9100
S3_REGION=us-east-1
S3_ACCESS_KEY_ID=pando-tests
S3_SECRET_ACCESS_KEY=${secret}
SSL_CERT_FILE=${W}/certs/public.crt
PANDO_ARGS="--cache ${W}/cache"
EOF
	cat >/etc/pando/attach/sd.env <<EOF
PANDO_BRANCH=sd
PANDO_DEVICE=${DEV}
PANDO_ATTACH_ARGS="--state ${W}/state --record false"
EOF
)
store pando init sd $((1 << 30)) >>"${LOG}" 2>&1 || fail "init failed"
head -c $((64 << 20)) /dev/urandom >"${W}/src"

systemctl start "${U}" || fail "install: systemctl start failed"
active install
first=${pid}
mkfs.ext4 -q "${DEV}" || fail "install: mkfs.ext4 failed"
mount "${DEV}" "${MNT}" || fail "install: mount failed"
files 8 || fail "install: a write failed"
check install

t0=$(date '+%Y-%m-%d %H:%M:%S')
files 48 &
writer=$!
sleep 1
"${root}/packaging/install.sh" --from "${W}/rel" --restart 0.0.0-test.2 >>"${LOG}" 2>&1 ||
	fail "upgrade: install.sh --restart failed"
active upgrade
[[ ${pid} != "${first}" ]] || fail "upgrade: the daemon was not restarted"
exe=$(readlink "/proc/${pid}/exe")
[[ ${exe} == /usr/local/lib/pando/0.0.0-test.2/pando ]] || fail "upgrade: the daemon runs ${exe}"
journalctl -u "${U}" --since "${t0}" --no-pager >"${W}/journal" 2>&1
grep -q "drained sd" "${W}/journal" || fail "upgrade: the old daemon did not drain"
wait "${writer}" || fail "upgrade: a write failed during the restart"
writer=
check upgrade

second=${pid}
restarts=$(show NRestarts)
kill -KILL "${second}"
for _ in $(seq 120); do
	now=$(show NRestarts)
	[[ ${now} != "${restarts}" ]] && break
	sleep 0.5
done
active crash
[[ ${pid} != "${second}" ]] || fail "crash: systemd did not restart the daemon"
files 56 || fail "crash: a write failed after the restart"
check crash

systemctl stop "${U}" || fail "stop: systemctl stop failed"
result=$(show Result)
[[ ${result} == success ]] || fail "stop: the drain ended with ${result}"
[[ -b ${DEV} ]] || fail "stop: the device is gone"
systemctl start "${U}" || fail "stop: systemctl start failed"
active stop
files 64 || fail "stop: a write failed after the start"
check stop

umount "${MNT}" || fail "detach: umount failed"
store pando detach --device "${DEV}" >>"${LOG}" 2>&1 || fail "detach: pando detach failed"
for _ in $(seq 120); do
	state=$(show ActiveState)
	[[ ${state} == inactive ]] && break
	sleep 0.5
done
sleep 3
state=$(show ActiveState)
result=$(show Result)
[[ ${state} == inactive ]] || fail "detach: the unit is ${state}"
[[ ${result} == success ]] || fail "detach: the unit ended with ${result}"
say "detach: the unit stopped with status 0 and was not restarted"

rm -rf "${W}/cache" "${W}/state"
systemctl start "${U}" || fail "store: systemctl start failed"
active store
mount "${DEV}" "${MNT}" || fail "store: mount failed"
check store
umount "${MNT}" || fail "store: umount failed"
store pando detach --device "${DEV}" >>"${LOG}" 2>&1 || fail "store: detach failed"

if systemctl start pando-gc@missing.service 2>>"${LOG}"; then fail "gc: a store with no env file ran"; fi
say "gc: a store with no env file does not run"
printf '' >/etc/pando/gc/root.env
printf 'PANDO_GC_ARGS="--remote s3://other"\n' >/etc/pando/gc/other.env
t0=$(date '+%Y-%m-%d %H:%M:%S')
for g in root other; do
	[[ $(systemctl is-enabled "pando-gc@${g}.timer" 2>/dev/null || true) == disabled ]] || fail "gc ${g}: the timer is not installed and off"
	systemctl start "pando-gc@${g}.service" ||
		fail "gc ${g}: the unit failed: $(journalctl -u "pando-gc@${g}.service" --since "${t0}" --no-pager -o cat | tail -1 || true)"
	report=$(journalctl -u "pando-gc@${g}.service" --since "${t0}" --no-pager -o cat | grep "live segments" || true)
	[[ -n ${report} ]] || fail "gc ${g}: no report in the journal"
	[[ ${report} != *", deleted"* ]] || fail "gc ${g}: the report-only run deleted: ${report}"
	say "gc ${g}: ${report}"
done
bound=$(cat /var/cache/pando-gc/root/store || true)
[[ ${bound} == *"|s3://" ]] || fail "gc: the root store's cache is bound to ${bound}"
bound=$(cat /var/cache/pando-gc/other/store || true)
[[ ${bound} == *"|s3://other" ]] || fail "gc: the other store's cache is bound to ${bound}"
say "gc: each store has a cache of its own"
systemctl enable --now pando-gc@other.timer >>"${LOG}" 2>&1 || fail "gc: enabling the timer failed"
[[ $(systemctl is-active pando-gc@other.timer || true) == active ]] || fail "gc: the enabled timer is not active"
[[ $(systemctl is-enabled pando-gc@root.timer 2>/dev/null || true) == disabled ]] || fail "gc: enabling one store's timer enabled another's"
systemctl disable --now pando-gc@other.timer >>"${LOG}" 2>&1 || fail "gc: disabling the timer failed"
say "gc: the timer runs for the one store it was enabled for"

(umask 077 && grep -v '^PANDO_ARGS=' /etc/pando/pando.env >/etc/pando/stores/sd.env && echo 'PANDO_REMOTE=s3://' >>/etc/pando/stores/sd.env)
systemctl start pando-serve@sd.service ||
	fail "serve: the unit failed: $(journalctl -u pando-serve@sd.service --no-pager -o cat | tail -1 || true)"
refs=$(/usr/local/bin/pando --socket /run/pando/serve/sd.sock --json refs 2>>"${LOG}")
grep -q '"branch":"sd"' <<<"${refs}" || fail "serve: refs on its socket did not list branch sd: ${refs}"
bound=$(cat /var/cache/pando-serve/sd/store || true)
[[ ${bound} == *"|s3://" ]] || fail "serve: its cache is bound to ${bound}"
say "serve: pando-serve@ answered on its socket, with a cache of its own"

# ref NAME: the `refs` line of branch NAME from pando-serve@sd, empty when the store has none.
ref() {
	/usr/local/bin/pando --socket /run/pando/serve/sd.sock --json refs 2>>"${LOG}" | grep -F "\"branch\":\"$1\"" || true
}

# in_ctr SCRIPT: runs a shell script in the container that mounts the volume.
in_ctr() { docker exec "${CTR}" sh -c "$1"; }

printf 'PANDO_VOLUME_ARGS="--frontend fuse"\n' >/etc/pando/volume.env
systemctl start pando-volume.service ||
	fail "volume: the unit failed: $(journalctl -u pando-volume.service --no-pager -o cat | tail -1 || true)"
[[ -S /run/docker/plugins/pando.sock ]] || fail "volume: no plugin socket"
docker volume create -d pando -o store=sd -o size=$((256 << 20)) "${VOL}" >>"${LOG}" 2>&1 ||
	fail "volume: docker volume create failed: $(journalctl -u pando-volume.service --no-pager -o cat | tail -1 || true)"
made=$(ref "${VOL}")
[[ -n ${made} ]] || fail "volume: the store has no branch ${VOL}"
docker run -d --name "${CTR}" --network none -v "${VOL}":/w --entrypoint sleep pando-kernel-tests 3600 >>"${LOG}" 2>&1 ||
	fail "volume: the container did not start: $(journalctl -u pando-volume.service --no-pager -o cat | tail -1 || true)"
in_ctr 'head -c 8388608 /dev/urandom >/w/a && sha256sum /w/a >/w/a.sum && sync' || fail "volume: a write failed"
in_ctr 'sha256sum -c /w/a.sum' >>"${LOG}" 2>&1 || fail "volume: /w/a differs from what was written"
say "volume: a container writes to a FUSE volume of pando-volume.service"

kernel=$(uname -r)
say "kernel: ${kernel}"
IFS=.- read -r kmajor kminor _ <<<"${kernel}"
if ((kmajor > 6 || (kmajor == 6 && kminor >= 9))); then
	kept=$(systemctl show -P NFileDescriptorStore pando-serve@sd.service)
	if [[ -z ${kept} ]]; then
		say "takeover: this systemd does not show how many descriptors it keeps"
	elif [[ ${kept} != 1 ]]; then
		fail "takeover: systemd keeps ${kept} descriptors for pando-serve@sd, not the one FUSE connection"
	fi
	first=$(systemctl show -P MainPID pando-serve@sd.service)
	t0=$(date '+%Y-%m-%d %H:%M:%S')
	docker exec -d "${CTR}" sh -c 'head -c 4194304 /dev/urandom >/w/during && sync' || fail "takeover: the writer did not start"
	systemctl restart pando-serve@sd.service ||
		fail "takeover: systemctl restart failed: $(journalctl -u pando-serve@sd.service --no-pager -o cat | tail -1 || true)"
	second=$(systemctl show -P MainPID pando-serve@sd.service)
	[[ ${second} != "${first}" ]] || fail "takeover: pando-serve@sd was not restarted"
	again=
	for _ in $(seq 120); do
		if journalctl -u pando-volume.service --since "${t0}" --no-pager -o cat | grep -q "${VOL}: attached again"; then
			again=1
			break
		fi
		sleep 1
	done
	[[ -n ${again} ]] || fail "takeover: the plugin did not attach ${VOL} again"
	timeout 120 docker exec "${CTR}" sh -c 'sha256sum -c /w/a.sum' >>"${LOG}" 2>&1 ||
		fail "takeover: /w/a differs from what was written"
	timeout 120 docker exec "${CTR}" sh -c \
		'head -c 4194304 /dev/urandom >/w/b && sha256sum /w/b >/w/b.sum && sync && sha256sum -c /w/b.sum' >>"${LOG}" 2>&1 ||
		fail "takeover: a write after the restart failed"
	say "takeover: after systemctl restart pando-serve@sd the volume holds its files and takes writes"
else
	say "takeover: skipped: Linux ${kernel} is older than 6.9, which FUSE_NOTIFY_RESEND needs"
fi

docker rm -f "${CTR}" >>"${LOG}" 2>&1 || fail "remove: docker rm failed"
root0=$(grep -o '"root":"[^"]*"' <<<"${made}")
published=
for _ in $(seq 300); do
	now=$(ref "${VOL}")
	if [[ -n ${now} && ${now} != *"${root0}"* ]]; then
		published=1
		break
	fi
	sleep 1
done
[[ -n ${published} ]] || fail "remove: the unmount did not publish branch ${VOL}"
removed=
for _ in $(seq 120); do
	if docker volume rm "${VOL}" >>"${LOG}" 2>&1; then
		removed=1
		break
	fi
	sleep 1
done
[[ -n ${removed} ]] || fail "remove: docker volume rm failed"
left=$(ref "${VOL}")
[[ -z ${left} ]] || fail "remove: the branch ${VOL} the plugin made is still in the store"
say "remove: the unmount published branch ${VOL}, and docker volume rm deleted it"

systemctl stop pando-volume.service || fail "volume: systemctl stop pando-volume failed"
systemctl stop pando-serve@sd.service || fail "serve: systemctl stop failed"
say "RESULT pass"
