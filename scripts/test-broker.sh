#!/usr/bin/env bash
# Run with sudo after building the binary. All links and routes live in this namespace.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ ${1:-} != --inside ]]; then
    exec unshare --mount --net --pid --fork --kill-child --propagation private ./scripts/test-broker.sh --inside "$@"
fi
shift
mount -t sysfs sysfs /sys
ip link set lo up
ip link add xdp0 numrxqueues 2 numtxqueues 2 type veth peer name peer0 numrxqueues 2 numtxqueues 2
ip addr add 10.77.0.1/24 dev peer0
ip link set peer0 up
ip link set xdp0 up
# veth can deliver CHECKSUM_PARTIAL before final TCP checksums reach the wire.
ethtool -K peer0 tx off >/dev/null
if [[ ${1:-} == --mqttbenchserver ]]; then
    shift
    if [[ ! -f experiments/mqttbenchserver/run.py ]]; then
        echo '--mqttbenchserver requires the local experiments/mqttbenchserver/run.py runner' >&2
        exit 1
    fi
    mount -t proc proc /proc
    exec python3 experiments/mqttbenchserver/run.py "$@"
fi
exec python3 scripts/test_broker.py "$@"
