#!/usr/bin/env bash
# Runs the CS3339 game-server benchmark locally with a fresh server for every trial
set -Eeuo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

# Override any parameter by prefixing the command with KEY=value.
WORKERS="${WORKERS:-1 2 4 8 16 32}"

# Test player populations from 500 to 10000 in increments of 500.
PLAYERS="${PLAYERS:-$(seq -s ' ' 500 500 10000)}"

REPEATS="${REPEATS:-1}"
RATE="${RATE:-60}"
WARMUP="${WARMUP:-5}"
DURATION="${DURATION:-30}"
DRAIN="${DRAIN:-3}"
STOP_WAIT="${STOP_WAIT:-60}"
MAX_INFLIGHT="${MAX_INFLIGHT:-32}"
MAX_QUEUE="${MAX_QUEUE:-200000}"
PIN_WORKERS="${PIN_WORKERS:-1}"
PORT="${PORT:-9000}"
CONTROL_PORT="${CONTROL_PORT:-$((PORT + 1))}"
RESULTS_ROOT="${RESULTS_ROOT:-$ROOT/results}"

for exe in g++ timeout awk seq; do
    command -v "$exe" >/dev/null || {
        echo "Missing required tool: $exe" >&2
        exit 1
    }
done

for file in game_server.cpp load_generator.cpp; do
    [[ -f "$ROOT/$file" ]] || {
        echo "Missing source file: $ROOT/$file" >&2
        exit 1
    }
done

[[ "$REPEATS" =~ ^[1-9][0-9]*$ ]] || {
    echo 'REPEATS must be a positive integer.' >&2
    exit 1
}

[[ "$PORT" =~ ^[0-9]+$ && "$CONTROL_PORT" =~ ^[0-9]+$ ]] || {
    echo 'Invalid port number.' >&2
    exit 1
}

# Each process needs roughly one socket descriptor per player, plus overhead.
ulimit -n 65535 2>/dev/null || true

max_players=0

for p in $PLAYERS; do
    [[ "$p" =~ ^[1-9][0-9]*$ ]] || {
        echo "Invalid player count: $p" >&2
        exit 1
    }

    if (( p > max_players )); then
        max_players="$p"
    fi
done

open_limit="$(ulimit -n)"
needed_fds=$((max_players * 2 + 128))

if [[ "$open_limit" != 'unlimited' ]] && (( open_limit < needed_fds )); then
    echo "ERROR: per-process file descriptor limit is $open_limit; need roughly $needed_fds." >&2
    echo "Try: ulimit -n $needed_fds (or ask your administrator to raise the limit)." >&2
    exit 1
fi

RUN_DIR="$RESULTS_ROOT/$(date -u +%Y%m%dT%H%M%SZ)-$$"

mkdir -p "$RUN_DIR/bin"

server_pid=''

stop_server() {
    if [[ -n "$server_pid" ]]; then
        kill "$server_pid" 2>/dev/null || true
        wait "$server_pid" 2>/dev/null || true
        server_pid=''
    fi
}

trap stop_server EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Validate by column name instead of fixed numeric column positions.
# Rate-limited and rejected requests are retained as saturation measurements.
validate_client() {
    awk -F, '
        NR == 1 {
            for (i = 1; i <= NF; i++) col[$i] = i
            fields = NF

            n = split("control_done control_failed unanswered protocol_errors socket_failures ack_ok", required, " ")

            for (i = 1; i <= n; i++)
                if (!(required[i] in col)) {
                    bad = 1
                    exit 1
                }
        }

        NR == 2 {
            if (NF != fields) {
                bad = 1
                exit 1
            }

            for (i = 1; i <= n; i++)
                if ($(col[required[i]]) !~ /^[0-9]+$/) {
                    bad = 1
                    exit 1
                }

            good = ($(col["control_done"]) == 1 &&
                    $(col["control_failed"]) == 0 &&
                    $(col["unanswered"]) == 0 &&
                    $(col["protocol_errors"]) == 0 &&
                    $(col["socket_failures"]) == 0 &&
                    $(col["ack_ok"]) > 0)
        }

        END {
            exit !(!bad && NR == 2 && good)
        }
    ' "$1"
}

validate_server() {
    awk -F, '
        NR == 1 {
            for (i = 1; i <= NF; i++) col[$i] = i
            fields = NF

            if (!("window_s" in col) ||
                !("received" in col) ||
                !("completed" in col)) {
                bad = 1
                exit 1
            }
        }

        NR == 2 {
            good = (NF == fields &&
                    $(col["window_s"]) ~ /^[0-9]+([.][0-9]+)?$/ &&
                    $(col["received"]) ~ /^[0-9]+$/ &&
                    $(col["completed"]) ~ /^[0-9]+$/ &&
                    $(col["window_s"]) > 0 &&
                    $(col["received"]) > 0 &&
                    $(col["completed"]) > 0)
        }

        END {
            exit !(!bad && NR == 2 && good)
        }
    ' "$1"
}

# Record information about the experimental environment.
{
    echo "Start UTC: $(date -u -Is)"
    echo "Hostname: $(hostname)"
    echo "Allowed logical CPUs: $(nproc)"
    echo "Open file limit: $open_limit"
    echo "Workers: $WORKERS"
    echo "Players: $PLAYERS"
    echo "Repeats: $REPEATS"
    echo "Rate: $RATE; warmup: $WARMUP; duration: $DURATION"
    echo "Worker affinity enabled: $PIN_WORKERS"
    echo "Kernel: $(uname -a)"

    echo 'Compiler:'
    g++ --version | head -n 1

    echo 'CPU:'
    if command -v lscpu >/dev/null; then
        lscpu
    fi

    echo 'Perf restrictions:'
    if [[ -r /proc/sys/kernel/perf_event_paranoid ]]; then
        cat /proc/sys/kernel/perf_event_paranoid
    fi

} > "$RUN_DIR/system.txt"

# Compile both C++ programs.
printf 'Building C++17 binaries...\n'

g++ -std=c++17 -O2 -Wall -Wextra -Wpedantic -pthread \
    "$ROOT/game_server.cpp" \
    -o "$RUN_DIR/bin/game_server"

g++ -std=c++17 -O2 -Wall -Wextra -Wpedantic -pthread \
    "$ROOT/load_generator.cpp" \
    -o "$RUN_DIR/bin/load_generator"

printf 'workers,players,repeat,status,exit_code,folder\n' \
    > "$RUN_DIR/trial_index.csv"

client_header=0
server_header=0
failures=0
trial_no=0

# Include a generous bound in case connections or the server control reply stall.
run_timeout="$(awk \
    -v a="$WARMUP" \
    -v b="$DURATION" \
    -v c="$DRAIN" \
    -v d="$STOP_WAIT" \
    'BEGIN {printf "%.0f", a+b+c+2*d+75}')"

for workers in $WORKERS; do

    [[ "$workers" =~ ^[1-9][0-9]*$ ]] || {
        echo "Invalid worker count: $workers" >&2
        exit 1
    }

    for players in $PLAYERS; do

        for ((repeat=1; repeat<=REPEATS; repeat++)); do

            trial_no=$((trial_no + 1))

            tag="w${workers}_p${players}_r${repeat}"
            folder="$RUN_DIR/$tag"

            mkdir -p "$folder"

            token="$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')"

            printf '\n[%d] Workers=%s Players=%s Repeat=%s\n' \
                "$trial_no" "$workers" "$players" "$repeat"

            # Start a fresh game server for each trial.
            "$RUN_DIR/bin/game_server" \
                --bind 127.0.0.1 \
                --port "$PORT" \
                --control-port "$CONTROL_PORT" \
                --workers "$workers" \
                --max-queue "$MAX_QUEUE" \
                --pin-workers "$PIN_WORKERS" \
                --control-token "$token" \
                --output "$folder/server.csv" \
                > "$folder/server.stdout.log" \
                2> "$folder/server.log" &

            server_pid=$!

            # Wait for the server to start listening.
            ready=0

            for ((attempt=1; attempt<=50; attempt++)); do

                if grep -q '^Listening on ' "$folder/server.log"; then
                    ready=1
                    break
                fi

                if ! kill -0 "$server_pid" 2>/dev/null; then
                    break
                fi

                sleep 0.1

            done

            if (( ready == 0 )); then

                echo "Server failed to start. See $folder/server.log" >&2
                rc=90

            else

                if timeout \
                    --signal=TERM \
                    --kill-after=5s \
                    "$run_timeout" \
                    "$RUN_DIR/bin/load_generator" \
                    --host 127.0.0.1 \
                    --port "$PORT" \
                    --control-port "$CONTROL_PORT" \
                    --control-token "$token" \
                    --workers "$workers" \
                    --players "$players" \
                    --rate "$RATE" \
                    --warmup "$WARMUP" \
                    --duration "$DURATION" \
                    --drain "$DRAIN" \
                    --stop-wait "$STOP_WAIT" \
                    --max-inflight "$MAX_INFLIGHT" \
                    --csv "$folder/client.csv" \
                    > "$folder/client.stdout.log" \
                    2> "$folder/client.log"; then

                    rc=0

                else

                    rc=$?

                fi

            fi

            # Stop the server before running the next trial.
            stop_server

            status='ok'
            reason=''

            # Validate the results.
            if (( rc != 0 )); then

                reason="Process exited with code $rc"

            elif [[ ! -s "$folder/server.csv" || ! -s "$folder/client.csv" ]]; then

                reason='Missing or empty CSV file'

            elif ! validate_client "$folder/client.csv"; then

                reason='Client CSV failed validation'

            elif ! validate_server "$folder/server.csv"; then

                reason='Server CSV failed validation'

            fi

            if [[ -n "$reason" ]]; then

                status='failed'
                failures=$((failures + 1))

                echo "FAILED (exit=$rc): $reason" >&2
                echo "Check $folder/client.log and $folder/server.log" >&2

            else

                # Create the client summary header.
                if (( client_header == 0 )); then

                    {
                        printf 'repeat,'
                        head -n 1 "$folder/client.csv"
                    } > "$RUN_DIR/client_summary.csv"

                    client_header=1

                fi

                # Create the server summary header.
                if (( server_header == 0 )); then

                    {
                        printf 'players,repeat,'
                        head -n 1 "$folder/server.csv"
                    } > "$RUN_DIR/server_summary.csv"

                    server_header=1

                fi

                # Append client measurements to the summary file.
                tail -n +2 "$folder/client.csv" |
                    while IFS= read -r line; do
                        printf '%s,%s\n' "$repeat" "$line"
                    done >> "$RUN_DIR/client_summary.csv"

                # Append server measurements to the summary file.
                tail -n +2 "$folder/server.csv" |
                    while IFS= read -r line; do
                        printf '%s,%s,%s\n' "$players" "$repeat" "$line"
                    done >> "$RUN_DIR/server_summary.csv"

                echo "OK: $folder/client.csv and server.csv"

            fi

            # Record trial status.
            printf '%s,%s,%s,%s,%s,%s\n' \
                "$workers" \
                "$players" \
                "$repeat" \
                "$status" \
                "$rc" \
                "$tag" \
                >> "$RUN_DIR/trial_index.csv"

        done

    done

done

printf '\nExperiment complete. Results: %s\n' "$RUN_DIR"

echo 'Summary files: trial_index.csv, client_summary.csv, server_summary.csv, system.txt'

if (( failures > 0 )); then
    echo "WARNING: $failures trial(s) failed; inspect their log files." >&2
    exit 1
fi
