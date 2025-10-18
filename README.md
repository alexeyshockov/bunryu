# BQ to DynamoDB data transfer experiments

## Key features

- [x] Parallel processing (each BigQuery Storage API read stream is processed in a separate thread)
- [x] Memory efficient (rows are read sequentially, not all at once)
- [x] Table or query results (for every query job BigQuery stores results in a temporary table)

DynamoDB destination:
- [x] Dynamic scaling (to warm up the destination table)
- [x] Exponential backoff on throttling
  
PostgreSQL destination (TODO):
- [ ] Direct COPY of BigQuery's Arrow response (via ADBC)
- [ ] pgvector support

## Usage

```shell
uv sync
uv run bq2dynamo sample_transfer.yaml
```

![Sample run](screenshot_sample_run.png)

## Usage (as a library)

TBD

## Source table or source query

TBD

## `bq2dynamo`

Design goals and limitations:
- destinations table may exist or not
  - if it does not, `bq2dynamo` creates it or fails (configurable)
- 0 downtime ingestion
    - "replace" strategy: rows from BigQuery are inserted into a staging table first, then a single transaction is used to swap the staging table with the production table
    - "merge" strategy: rows from each BigQuery Storage stream are inserted into a temporary staging table, then this table is MERGE-ed into the destination table


### Roadmap

- [ ] Configurable handlers (a handler can be specified in the config file, like `your_app.transfer:RowHandlerFactory`)
- [ ] AWS federated auth (common case, when running in Google Cloud)
- [ ] Dynamic table(s) (row values can be used to construct the table name)
- [ ] JSON/Record columns from BigQuery as native DynamoDB types (maps, lists)
- [ ] "delete" request support (like is a row has "is_deleted=1" in the source BigQuery table)


## `bq2postgres`

Design goals and limitations:
 - destination table should already exist
 - 0 downtime ingestion
   - "replace" strategy: rows from BigQuery are inserted into a staging table first, then a single transaction is used to swap the staging table with the production table
   - "merge" strategy: rows from each BigQuery Storage stream are inserted into a temporary staging table, then this table is MERGE-ed into the destination table
     - "custom_merge" strategy: a Jinja-templated MERGE query should be provided

### Roadmap

- [x] "replace" ingestion strategy
- [ ] "merge" ingestion strategy
- [ ] "custom_merge" ingestion strategy

## Roadmap (generic)

- [ ] Support source columns selection & filtering (translates directly to BigQuery Storage API)
- [ ] Docker image
- [ ] Web UI (in addition to the existing TUI)
- [ ] More examples
    - [ ] Airflow task
