# InfluxDB to ClickHouse migration helper

This tool imports data exported by `influx_inspect export` into ClickHouse. It runs in two stages:

1. Schema check
   - Inspects the input file.
   - Verifies the ClickHouse table schema.
   - Prints the DDL if the table is missing or incompatible.
   - Optionally executes the DDL.
2. Import
   - Streams the file in batches into ClickHouse.

The importer supports two modes:

- `wide`: Store all points in one table, ignoring the measurement name. Tag keys and field keys become columns.
- `json`: Store all points in one table with a JSON payload, so mixed formats can coexist.

## Build

```
make build
```

## Usage

Export from InfluxDB first:

```
# example
influx_inspect export -database homeassistant -datadir /var/lib/influxdb/data/ -waldir /var/lib/influxdb/wal/ -out /tspool/backup/homeassistant
```

Run schema check and import in `wide` mode:

```
./bin/influxdb-to-clickhouse --config ./config.wide.example.json
```

To run schema-only or auto-execute DDL, update the same config file:

- Set `stage` to `schema` to only check/print DDL.
- Set `execute_ddl` to `true` (and optionally `no_prompt` to `true`) to apply it.

Use JSON mode:

```
./bin/influxdb-to-clickhouse --config ./config.json.example.json
```

Example config files are included in the repo:

- [config.wide.example.json](config.wide.example.json)
- [config.json.example.json](config.json.example.json)

## Notes

- Lines starting with `#` are ignored.
- `ch_password` must be provided in the config file.
- `json` mode stores structured `tags` and `fields` in Map(String, String) columns.
- If schema is missing or incompatible and DDL is not executed, the import stage exits.
- Logs include schema scan stats and import progress to show activity.
- Schema scans are cached to a JSON file next to the input data with a `.schema` suffix.

## Config file

```
file_path      path to influx_inspect export file (required)
table          clickhouse table name (required)
ch_database    clickhouse database (required)
mode           wide | json (default: wide)
stage          schema | import | both (default: both)
batch_size     rows per insert (default: 10000)
execute_ddl    execute generated DDL
no_prompt      disable interactive prompt
time_type      clickhouse time column type (default: DateTime64(9, 'UTC'))
read_timeout   clickhouse read timeout (default: 60s)
```
