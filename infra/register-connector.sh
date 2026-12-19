#!/bin/sh
set -eu

connect_url="$1"
connector="$2"
configuration="$3"
connector_url="$connect_url/connectors/$connector"

put_json() {
    curl --silent --show-error --fail-with-body --connect-timeout 3 --max-time 10 \
        --retry 5 --retry-max-time 30 --retry-all-errors \
        --header 'Content-Type: application/json' --request PUT --data-binary "@$2" "$1"
    printf '\n'
}

if [ "$#" -eq 5 ]; then
    put_json "$4/_index_template/minibank-transactions" "$5"
fi

for attempt in $(seq 1 60); do
    if curl --silent --fail --connect-timeout 2 --max-time 4 "$connect_url/connectors" > /dev/null; then
        break
    fi
    if [ "$attempt" -eq 60 ]; then
        printf 'Kafka Connect did not become ready at %s\n' "$connect_url" >&2
        exit 1
    fi
    sleep 2
done

put_json "$connector_url/config" "$configuration"

for attempt in $(seq 1 60); do
    status=$(curl --silent --fail --connect-timeout 2 --max-time 4 "$connector_url/status" || true)
    running=$(printf '%s\n' "$status" | grep -oE '"state"[[:space:]]*:[[:space:]]*"RUNNING"' | wc -l)
    if [ "$running" -eq 2 ]; then
        printf '%s is running with one task\n' "$connector"
        exit 0
    fi
    if printf '%s\n' "$status" | grep -qE '"state"[[:space:]]*:[[:space:]]*"FAILED"'; then
        break
    fi
    sleep 2
done

printf '%s did not become ready: %s\n' "$connector" "$status" >&2
exit 1
