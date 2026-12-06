CREATE TABLE IF NOT EXISTS
`ethereum-onchain-pipeline.ethereum_analytics.cloud_sync_checkpoints`
(
    pipeline_name STRING NOT NULL,
    last_synced_block INT64 NOT NULL,
    last_batch_start_block INT64 NOT NULL,
    last_batch_end_block INT64 NOT NULL,
    last_synced_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
);