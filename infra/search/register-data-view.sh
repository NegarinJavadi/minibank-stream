#!/bin/sh
set -eu

api=http://127.0.0.1:5601/api/data_views
view_id=minibank-transactions
status=$(curl --silent --show-error --max-time 10 --output /dev/null --write-out '%{http_code}' \
    "$api/data_view/$view_id")

case "$status" in
    200) ;;
    404)
        curl --fail-with-body --silent --show-error --max-time 15 \
            --header 'kbn-xsrf: minibank' \
            --json '{"data_view":{"id":"minibank-transactions","name":"MiniBank Transactions","title":"transactions.enriched","timeFieldName":"occurred_at","allowNoIndex":true}}' \
            "$api/data_view" > /dev/null
        ;;
    *)
        printf 'Kibana data view lookup returned HTTP %s\n' "$status" >&2
        exit 1
        ;;
esac

curl --fail-with-body --silent --show-error --max-time 10 \
    --header 'kbn-xsrf: minibank' \
    --json '{"data_view_id":"minibank-transactions","force":false}' "$api/default" > /dev/null
printf '%s\n' 'The MiniBank Transactions data view is ready.'
