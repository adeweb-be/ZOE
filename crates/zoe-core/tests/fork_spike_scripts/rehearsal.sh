#!/usr/bin/env bash
# The upgrade rehearsal of step 3 on a synthetic stand-in. Run it under the
# heavy and Plone locks. Every store it writes is under var/rehearsal and
# var/zoe of the build, and goes at the end.
set -euo pipefail
cd ~/.cache/zoe-build/ZOE-323/proto
T=$PWD/target/plone/zoe
P=~/.cache/zoe-build/ZOE-323/probe_plone
PY=$T/parts/instance/bin/interpreter
export LC_ALL=C.UTF-8 ZOE_PLONE_ADMIN_FILE=$PWD/target/plone/admin
export ZOE_PLONE_BACKENDS=registry,catalog ZOE_PLONE_CATALOG_MODE=compare
W=$T/var/rehearsal
rm -rf "$W" "$T/var/zoe" "$T/var/blobstorage"
mkdir -p "$W"
hash() { "$PY" "$P/hashes.py" "$T/var/zoe" "$T/var/blobstorage"; }
fork() { BASE="$T/var/zoe" FORK="$1" BLOBS="$T/var/blobstorage" "$PY" -c 'import os, zoe._zoe as z; print(z._create_fork(os.environ["BASE"], os.environ["FORK"], base_blob_dir=os.environ["BLOBS"]).hex())'; }
ZCONF=$T/parts/instance/etc/zope.conf
cp "$ZCONF" "$W/../zope.conf.orig"
trap 'cp "$W/../zope.conf.orig" "$ZCONF"' EXIT
conf() { sed "s#^\( *path \).*/var/zoe\$#\1$1#; /blob-dir/d" "$W/../zope.conf.orig" > "$2"; }
# Run the instance on the configuration $1, then put the original back.
on() { local c="$1"; shift; cp "$c" "$ZCONF"; rm -f "$W/counts.jsonl"; ZOE_PLONE_CATALOG_COUNTS="$W/counts.jsonl" "$T/bin/instance" "$@"; local s=$?; cp "$W/../zope.conf.orig" "$ZCONF"; echo "catalog counts: $(cat "$W/counts.jsonl" 2>/dev/null)" >&2; return $s; }
echo "== stand-in"
"$T/bin/instance" run plone/set_admin.py
"$T/bin/instance" run plone/create_site.py rehearsal
"$T/bin/instance" run "$P/stand_in.py" "${ITEMS:-200}" "${VERSION:-6025}" | tail -1
echo "base: $(hash)"
du -sh "$T/var/zoe" "$T/var/blobstorage" || true
echo "== case 1: a fork at the last tid of a base that no process writes"
t=$(date +%s.%N); echo "fork tid $(fork "$W/fork1")"; echo "made in $(echo "$(date +%s.%N) - $t" | bc) s"
conf "$W/fork1" "$W/fork1.conf"
on "$W/fork1.conf" run "$P/upgrade.py" | tail -1
echo "base: $(hash)"
du -sh "$W/fork1"
echo "== case 1b: the fork opens again, with its upgrade"
on "$W/fork1.conf" run "$P/upgrade.py" | tail -1
echo "base: $(hash)"
echo "== case 2: a fork at the last tid, then the base changes its registry"
echo "fork tid $(fork "$W/fork2")"
"$T/bin/instance" run "$P/base_write.py" | tail -1
echo "base after its own write: $(hash)"
conf "$W/fork2" "$W/fork2.conf"
on "$W/fork2.conf" run "$P/upgrade.py" | tail -1 || true
echo "base: $(hash)"
echo "== case 3: the old fork 1 after the base moved on: it owns the namespace"
on "$W/fork1.conf" run "$P/upgrade.py" | tail -1 || true
echo "base: $(hash)"
rm -rf "$W" "$T/var/zoe" "$T/var/blobstorage" "$W/../zope.conf.orig"
echo "== done"
