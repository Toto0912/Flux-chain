#!/usr/bin/env bash
# Run a compiled Linux test binary with private mount and network namespaces.
# The controlled DNS server binds only the new loopback. No host files change.
set -euo pipefail
exec unshare --mount --net --propagation private bash -euo pipefail -c '
    ip link set lo up
    mount -t tmpfs -o size=1m,mode=0700 tmpfs /dev/shm
    printf "127.0.0.1 localhost\n::1 localhost\n192.0.2.11 game.test\n" > /dev/shm/hosts
    printf "nameserver 127.0.0.1\nsearch wrong.test\noptions ndots:5 attempts:1 timeout:1\n" > /dev/shm/resolv.conf
    printf "hosts: files dns\n" > /dev/shm/nsswitch.conf
    for file in hosts nsswitch.conf resolv.conf; do
        mount --bind "/dev/shm/$file" "/etc/$file"
    done
    export FC_DNS_FIXTURE=1
    exec "$@"
' nft-dns-fixture "$@"
