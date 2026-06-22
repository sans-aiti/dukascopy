#!/bin/bash

# ==============================================================================
# Script to Backfill W1 Candles to ClickHouse in Batches using Docker
#
# This script reads configuration from a .env file and processes data
# year by year, instrument by instrument, to avoid the
# "Too many partitions for single INSERT block" error.
# ==============================================================================

# Exit the script immediately if any command fails (safer)
set -e
set -o pipefail

# --- 1. Read Configuration from .env ---
if [ ! -f .env ]; then
    echo "❌ Error: .env file not found!"
    exit 1
fi

# Use 'set -a' to automatically export all variables defined in the .env file.
# This is a safer and more robust way to load the configuration.
set -a
source .env
set +a
echo "✅ Configuration from .env loaded successfully."

# --- Define the Client Command using Docker ---
# This command will run clickhouse-client in a temporary container.
CLIENT_CMD="docker run --rm -i --network=host clickhouse/clickhouse-client"

# --- 2. Calculate Year Range ---
START_YEAR=$(echo "$START_DATE" | cut -d'-' -f1)
END_YEAR=$(echo "$END_DATE" | cut -d'-' -f1)

echo "🚀 Starting backfill process for W1 candles from $START_YEAR to $END_YEAR..."
start_time=$(date +%s)

# --- 3. Fetch List of Active Instruments ---
# Execute the client command defined above.
INSTRUMENTS=$($CLIENT_CMD \
    --host="$CLICKHOUSE_HOST" \
    --port="$CLICKHOUSE_PORT" \
    --user="$CLICKHOUSE_USER" \
    --password="$CLICKHOUSE_PASSWORD" \
    --database="$CLICKHOUSE_DB" \
    --query="SELECT name FROM geonera.instruments WHERE is_active = true" \
    --format=TabSeparated)

echo "ℹ️  Found $(echo "$INSTRUMENTS" | wc -l) active instruments to process."
echo "-----------------------------------------------------"

# --- 4. Main Loop: Year by Year, Instrument by Instrument ---
for (( YEAR=START_YEAR; YEAR<=END_YEAR; YEAR++ )); do
    for INSTRUMENT in $INSTRUMENTS; do

        BATCH_START_DATE="$YEAR-01-01 00:00:00"
        BATCH_END_DATE="$((YEAR + 1))-01-01 00:00:00"

        echo "➡️  Processing: Instrument=$INSTRUMENT, Year=$YEAR"

        QUERY="
        INSERT INTO geonera.candles (
           timestamp, instrument, timeframe, open, high, low, close, tick_count,
           min_spread, max_spread, avg_spread, total_bid_volume, total_ask_volume, vwap, version
        )
        SELECT
           toStartOfWeek(t.timestamp, 1) AS candle_timestamp,
           t.instrument,
           'w1' AS timeframe,
           argMin(t.bid, t.timestamp) AS open,
           max(t.bid) AS high,
           min(t.bid) AS low,
           argMax(t.bid, t.timestamp) AS close,
           count() AS tick_count,
           min(t.ask - t.bid) AS min_spread,
           max(t.ask - t.bid) AS max_spread,
           avg(t.ask - t.bid) AS avg_spread,
           sum(t.bid_volume) AS total_bid_volume,
           sum(t.ask_volume) AS total_ask_volume,
           if(
               sum(CAST(t.bid_volume + t.ask_volume, 'UInt64')) > 0,
               sum(
                   CAST((t.bid + t.ask) / 2, 'Decimal64(5)') * CAST(t.bid_volume + t.ask_volume, 'UInt64')
               ) / sum(CAST(t.bid_volume + t.ask_volume, 'UInt64')),
               0
           ) AS vwap,
           now() AS version
        FROM
           geonera.ticks AS t
        WHERE
           t.instrument = '$INSTRUMENT'
           AND t.timestamp >= '$BATCH_START_DATE' AND t.timestamp < '$BATCH_END_DATE'
           AND t.timestamp >= toDateTime('$START_DATE') AND t.timestamp <= toDateTime('$END_DATE')
        GROUP BY
           candle_timestamp,
           t.instrument
        ORDER BY
           candle_timestamp;
        "

        # Execute the query using the Docker command
        $CLIENT_CMD \
            --host="$CLICKHOUSE_HOST" \
            --port="$CLICKHOUSE_PORT" \
            --user="$CLICKHOUSE_USER" \
            --password="$CLICKHOUSE_PASSWORD" \
            --database="$CLICKHOUSE_DB" \
            --multiquery --query="$QUERY"
    done
done

# --- 5. Finish ---
end_time=$(date +%s)
duration=$((end_time - start_time))
echo "-----------------------------------------------------"
echo "✅ W1 backfill process completed."
echo "⏱️  Total time: $((duration / 3600)) hours, $(((duration / 60) % 60)) minutes, $((duration % 60)) seconds."