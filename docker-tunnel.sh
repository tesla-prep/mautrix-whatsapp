#!/bin/bash
# Invoked by docker-run.sh only inside the dedicated bridge network namespace.
set -euo pipefail
uid=$1
gid=$2
[[ $uid =~ ^[1-9][0-9]*$ && $gid =~ ^[1-9][0-9]*$ ]] || { echo "Tunnel mode requires a non-root bridge UID and GID" >&2; exit 1; }
umask 077
runtime=$(mktemp -d /run/wa-egress.XXXXXXXX)
router=
bridge=
cleanup() {
  if [[ -n $bridge ]]; then kill -TERM "$bridge" 2>/dev/null || true; fi
  if [[ -n $router ]]; then kill -TERM "$router" 2>/dev/null || true; fi
  wait || true
  rm -f "$runtime/router.json" "$runtime/sources"
  rmdir "$runtime"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

WA_TUNNEL_PLAN=$(mautrix-whatsapp --prepare-tunnel /data/config.yaml "$runtime")
export WA_TUNNEL_PLAN
sing-box check -c "$runtime/router.json"
sing-box run -c "$runtime/router.json" &
router=$!
for ((i=0; i<100; i++)); do
  kill -0 "$router"
  if ip -4 addr show dev wa-tun 2>/dev/null | grep -q '198.18.0.1/'; then break; fi
  sleep 0.1
done
ip link show dev wa-tun >/dev/null

# Only this container's unprivileged bridge and its children enter the tunnel.
# The terminal rules remain when the TUN disappears. Local appservice replies
# and the Matrix homeserver stay on the directly connected Docker subnet.
for family in -4 -6; do
  ip "$family" rule add pref 103 uidrange "$uid-$uid" unreachable
  ip "$family" rule add pref 102 uidrange "$uid-$uid" lookup 2026
  while read -r subnet _; do
    [[ $subnet == */* ]] || continue
    ip "$family" rule add pref 101 uidrange "$uid-$uid" to "$subnet" lookup main
  done < <(ip "$family" route show dev eth0 proto kernel)
done
ip -4 rule add pref 100 uidrange "$uid-$uid" from 198.19.0.0/16 lookup 2026
ip -6 rule add pref 100 uidrange "$uid-$uid" from fd57:4101:1::/48 lookup 2026
ip -4 route add default dev wa-tun src 198.18.0.1 table 2026
ip -6 route add default dev wa-tun src fd57:4101::1 table 2026
while read -r v4 v6; do
  ip -4 addr add "$v4/32" dev wa-tun
  ip -6 addr add "$v6/128" dev wa-tun nodad
done < "$runtime/sources"

su-exec "$uid:$gid" /usr/bin/mautrix-whatsapp &
bridge=$!
wait -n "$router" "$bridge"
