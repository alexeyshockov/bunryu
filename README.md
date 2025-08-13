# BQ to DynamoDB data transfer experiments

## Key features

- [x] Parallel processing (each BigQuery Storage API read stream is processed in a separate thread)
- [x] Memory efficient (rows are read sequentially, not all at once)

BigQuery source:
- [x] Table or query results (BigQuery stores results in a temporary table for each query)

DynamoDB destination:
- [x] Dynamic scaling (to warm up the destination table)
- [x] Exponential backoff on throttling

## Usage

```shell
uv sync
uv run -m bq_to_dynamo sample_transfer.yaml
```

![Sample run](screenshot_sample_run.png)

## Roadmap

- [ ] More examples
- [ ] Configurable handles (a handler can be specified in the config file, like `your_app.transfer:RowHandlerFactory`)
- [ ] Support source columns selection & filtering (translates directly BigQuery Storage API)
- [ ] AWS federated auth (common case, when running in Google Cloud)
- [ ] Docker image
- [ ] Airflow task example
