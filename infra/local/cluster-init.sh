#!/bin/sh
# One-shot initialisation of the local Valkey Cluster.
#
# 1. Waits until every node from CLUSTER_NODES answers PING.
# 2. If the nodes already form a cluster (e.g. on a repeated "docker compose up"
#    with the data volumes kept), it does not modify anything. If every node is
#    empty, it creates the cluster with "valkey-cli --cluster create".
# 3. Waits until the cluster is stable (see is_stable) for STABLE_FOR seconds.
#    Faults must not be injected before that: right after the cluster is created
#    the replicas are still in their initial sync, and a replica without a
#    complete copy of the data does not start a failover.
#
# Exit codes:
#   0  cluster stable
#   1  configuration error (CLUSTER_NODES missing or empty)
#   2  some node did not answer PING within PING_TIMEOUT seconds
#   3  inconsistent state: some nodes belong to a cluster, others are empty;
#      nothing is touched (clean up with "docker compose down -v")
#   4  "valkey-cli --cluster create" failed
#   5  cluster not stable within STABLE_TIMEOUT seconds
#
# Written for POSIX sh (dash is /bin/sh in the valkey image). Besides valkey-cli
# it uses coreutils/awk/sed from the image; "timeout" bounds every call so a
# hanging node cannot block the script.
set -u

log() {
    printf '%s [cluster-init] %s\n' "$(date -u +%H:%M:%S)" "$*"
}

[ -n "${CLUSTER_NODES:-}" ] || {
    log "CLUSTER_NODES must list the nodes as host:port separated by spaces"
    exit 1
}
NODES=$CLUSTER_NODES
REPLICAS=${CLUSTER_REPLICAS:-1}
PING_TIMEOUT=${PING_TIMEOUT:-60}
STABLE_TIMEOUT=${STABLE_TIMEOUT:-120}
STABLE_FOR=${STABLE_FOR:-5}
CALL_TIMEOUT=${CALL_TIMEOUT:-2}

N=0
for _ in $NODES; do N=$((N + 1)); done
PRIMARIES=$((N / (REPLICAS + 1)))

# cli HOST:PORT ARGS... - runs one valkey-cli command; prints the reply without
# CR characters (INFO replies use CRLF line endings), nothing on failure.
# The variable has its own name, so callers looping over "addr" are not affected.
cli() {
    cli_addr=$1
    shift
    timeout "$CALL_TIMEOUT" valkey-cli -h "${cli_addr%:*}" -p "${cli_addr##*:}" "$@" 2>/dev/null | tr -d '\r'
}

# field TEXT NAME - value of "NAME:value" in an INFO / CLUSTER INFO reply.
field() {
    printf '%s\n' "$1" | sed -n "s/^$2://p"
}

# is_number VALUE - true for a non-empty string of digits (guards numeric tests
# against empty or garbled replies).
is_number() {
    case $1 in
    '' | *[!0-9]*) return 1 ;;
    esac
    return 0
}

wait_for_ping() {
    deadline=$(($(date +%s) + PING_TIMEOUT))
    for addr in $NODES; do
        until [ "$(cli "$addr" PING)" = PONG ]; do
            if [ "$(date +%s)" -ge "$deadline" ]; then
                log "node $addr did not answer PING within ${PING_TIMEOUT}s"
                exit 2
            fi
            sleep 1
        done
    done
    log "all $N nodes answer PING"
}

# Prints "fresh" (no node knows any peer and no slot is assigned), "existing"
# (every node knows all N nodes) or "mixed" (anything else).
cluster_status() {
    fresh=0
    joined=0
    for addr in $NODES; do
        info=$(cli "$addr" CLUSTER INFO)
        known=$(field "$info" cluster_known_nodes)
        assigned=$(field "$info" cluster_slots_assigned)
        if [ "$known" = 1 ] && [ "$assigned" = 0 ]; then
            fresh=$((fresh + 1))
        elif [ "$known" = "$N" ]; then
            joined=$((joined + 1))
        fi
    done
    if [ "$fresh" -eq "$N" ]; then
        echo fresh
    elif [ "$joined" -eq "$N" ]; then
        echo existing
    else
        echo mixed
    fi
}

# One stability check. Returns 0 when, seen from every node:
#   - cluster_state:ok, 16384 slots ok, all N nodes known;
#   - CLUSTER NODES lists all N nodes, none of them flagged fail / fail? /
#     handshake / noaddr, and every link is connected;
#   - every replica has master_link_status:up and has reached the replication
#     offset of its primary; every primary has at least REPLICAS connected replicas;
#   - there are exactly PRIMARIES primaries and N - PRIMARIES replicas.
# Otherwise returns 1 and stores the first problem found in REASON.
is_stable() {
    primaries=0
    replicas=0
    for addr in $NODES; do
        info=$(cli "$addr" CLUSTER INFO)
        state=$(field "$info" cluster_state)
        if [ "$state" != ok ]; then
            REASON="$addr: cluster_state=${state:-no reply}"
            return 1
        fi
        slots=$(field "$info" cluster_slots_ok)
        if [ "$slots" != 16384 ]; then
            REASON="$addr: cluster_slots_ok=$slots"
            return 1
        fi
        known=$(field "$info" cluster_known_nodes)
        if [ "$known" != "$N" ]; then
            REASON="$addr: cluster_known_nodes=$known"
            return 1
        fi
        # CLUSTER NODES columns: id addr flags primary ping pong epoch link-state slots...
        # An empty or cut reply (e.g. a timeout) must not pass the flag check, so
        # the number of lines is checked first.
        nodes=$(cli "$addr" CLUSTER NODES)
        lines=$(printf '%s\n' "$nodes" | grep -c .)
        if [ "$lines" -ne "$N" ]; then
            REASON="$addr: CLUSTER NODES returned $lines lines, expected $N"
            return 1
        fi
        # Whole flags only: "fail" and "fail?" match, "nofailover" does not.
        bad=$(printf '%s\n' "$nodes" |
            awk '$3 ~ /(^|,)(fail[?]?|handshake|noaddr)(,|$)/ || $8 != "connected" { printf "%s(%s,%s) ", $2, $3, $8 }')
        if [ -n "$bad" ]; then
            REASON="$addr sees: $bad"
            return 1
        fi

        repl=$(cli "$addr" INFO replication)
        role=$(field "$repl" role)
        case $role in
        master)
            primaries=$((primaries + 1))
            connected=$(field "$repl" connected_slaves)
            if ! is_number "$connected" || [ "$connected" -lt "$REPLICAS" ]; then
                REASON="$addr: primary with connected_slaves=${connected:-?}"
                return 1
            fi
            ;;
        slave)
            replicas=$((replicas + 1))
            link=$(field "$repl" master_link_status)
            if [ "$link" != up ]; then
                REASON="$addr: replica with master_link_status=$link"
                return 1
            fi
            # The primary offset is read first and the replica offset after it:
            # the replica is in sync when it has reached at least that offset.
            # Unlike equality of two reads, this also holds under write traffic.
            primary="$(field "$repl" master_host):$(field "$repl" master_port)"
            poff=$(field "$(cli "$primary" INFO replication)" master_repl_offset)
            roff=$(field "$(cli "$addr" INFO replication)" slave_repl_offset)
            if ! is_number "$poff" || ! is_number "$roff" || [ "$roff" -lt "$poff" ]; then
                REASON="$addr: replica offset ${roff:-?} behind primary $primary offset ${poff:-?}"
                return 1
            fi
            ;;
        *)
            REASON="$addr: role=${role:-no reply}"
            return 1
            ;;
        esac
    done
    if [ "$primaries" -ne "$PRIMARIES" ] || [ "$replicas" -ne $((N - PRIMARIES)) ]; then
        REASON="$primaries primaries / $replicas replicas, expected $PRIMARIES / $((N - PRIMARIES))"
        return 1
    fi
    return 0
}

# Polls is_stable once per second until it has held for at least STABLE_FOR
# seconds. "date +%s" has a resolution of 1 s, so the difference of whole
# seconds must be greater than STABLE_FOR (">=" could accept STABLE_FOR - 1 s).
wait_for_stability() {
    deadline=$(($(date +%s) + STABLE_TIMEOUT))
    since=""
    last=""
    REASON=""
    while :; do
        now=$(date +%s)
        if is_stable; then
            if [ -z "$since" ]; then
                since=$now
                log "cluster looks stable, confirming for ${STABLE_FOR}s"
            fi
            if [ $((now - since)) -gt "$STABLE_FOR" ]; then
                return 0
            fi
        else
            since=""
            # Log only changes, not the same reason every second.
            if [ "$REASON" != "$last" ]; then
                log "waiting: $REASON"
                last=$REASON
            fi
        fi
        if [ "$now" -ge "$deadline" ]; then
            log "cluster not stable within ${STABLE_TIMEOUT}s; last problem: $REASON"
            exit 5
        fi
        sleep 1
    done
}

wait_for_ping

# A transient "mixed" state is possible right after the nodes start, so the
# classification is retried for a few seconds before giving up.
tries=0
status=$(cluster_status)
while [ "$status" = mixed ] && [ "$tries" -lt 10 ]; do
    sleep 1
    tries=$((tries + 1))
    status=$(cluster_status)
done

case $status in
fresh)
    log "no cluster yet, creating it ($PRIMARIES primaries, $REPLICAS replica(s) each)"
    # $NODES is intentionally unquoted: one argument per node.
    # shellcheck disable=SC2086
    if ! timeout 120 valkey-cli --cluster create $NODES --cluster-replicas "$REPLICAS" --cluster-yes; then
        log "valkey-cli --cluster create failed"
        exit 4
    fi
    ;;
existing)
    log "cluster already exists, leaving it untouched"
    ;;
*)
    log "inconsistent state: some nodes are in a cluster, some are empty; not touching it"
    for addr in $NODES; do
        log "$addr: known_nodes=$(field "$(cli "$addr" CLUSTER INFO)" cluster_known_nodes)"
    done
    exit 3
    ;;
esac

wait_for_stability
log "cluster stable:"
cli "${NODES%% *}" CLUSTER NODES | sort -k2
exit 0
