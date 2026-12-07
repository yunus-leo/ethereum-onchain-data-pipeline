from datetime import datetime, timedelta, timezone
import os

from airflow.sdk.exceptions import AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task
from airflow.task.trigger_rule import TriggerRule

from google.cloud import bigquery


@dag(
    dag_id="ethereum_incremental_ingestion",
    description=(
        "Incrementally ingest finalized Ethereum blocks, "
        "validate data, build dbt models, and prepare cloud sync"
    ),
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["ethereum", "ingestion", "dbt", "cloud"],
)
def ethereum_incremental_ingestion():

    # ---------------------------------------------------------
    # 1. Determine the next Ethereum ingestion range
    # ---------------------------------------------------------

    @task
    def determine_block_range():
        import requests

        from ethereum_pipeline.rpc import rpc_call

        postgres_hook = PostgresHook(
            postgres_conn_id="ethereum_postgres"
        )

        checkpoint = postgres_hook.get_first(
            """
            SELECT last_processed_block
            FROM control.pipeline_checkpoints
            WHERE pipeline_name = %s
            """,
            parameters=("ethereum_mainnet",),
        )

        if checkpoint is None:
            raise ValueError(
                "Ethereum checkpoint not found. "
                "Run the initial historical backfill first."
            )

        last_processed_block = int(checkpoint[0])
        start_block = last_processed_block + 1

        rpc_url = os.environ.get("ETHEREUM_RPC_URL")

        if not rpc_url:
            raise ValueError(
                "ETHEREUM_RPC_URL is not configured."
            )

        with requests.Session() as session:
            finalized_block = rpc_call(
                session,
                rpc_url,
                "eth_getBlockByNumber",
                ["finalized", False],
            )

        if not finalized_block or not finalized_block.get("number"):
            raise RuntimeError(
                "Could not retrieve the finalized Ethereum block."
            )

        finalized_height = int(
            finalized_block["number"],
            16,
        )

        if start_block > finalized_height:
            raise AirflowSkipException(
                "No new finalized Ethereum blocks are available."
            )

        end_block = min(
            finalized_height,
            start_block + 9,
        )

        print(
            f"Next ingestion range: "
            f"{start_block} to {end_block}"
        )

        return {
            "start_block": start_block,
            "end_block": end_block,
        }

    range_info = determine_block_range()

    # ---------------------------------------------------------
    # 2. Ingest Ethereum blocks into PostgreSQL
    # ---------------------------------------------------------

    ingest_blocks = BashOperator(
        task_id="ingest_ethereum_blocks",
        bash_command=(
            "/opt/airflow/pipeline-venv/bin/python "
            "/opt/airflow/scripts/load_block_data.py "
            "--start-block "
            "{{ ti.xcom_pull(task_ids='determine_block_range')['start_block'] }} "
            "--end-block "
            "{{ ti.xcom_pull(task_ids='determine_block_range')['end_block'] }}"
        ),
        do_xcom_push=False,
    )

    # ---------------------------------------------------------
    # 3. Validate the ingested PostgreSQL batch
    # ---------------------------------------------------------

    check_gaps = BashOperator(
        task_id="check_block_gaps",
        bash_command=(
            "/opt/airflow/pipeline-venv/bin/python "
            "/opt/airflow/scripts/check_block_gaps.py "
            "--start-block "
            "{{ ti.xcom_pull(task_ids='determine_block_range')['start_block'] }} "
            "--end-block "
            "{{ ti.xcom_pull(task_ids='determine_block_range')['end_block'] }}"
        ),
        do_xcom_push=False,
    )

    check_completeness = BashOperator(
        task_id="check_block_completeness",
        bash_command=(
            "/opt/airflow/pipeline-venv/bin/python "
            "/opt/airflow/scripts/check_block_completeness.py "
            "--start-block "
            "{{ ti.xcom_pull(task_ids='determine_block_range')['start_block'] }} "
            "--end-block "
            "{{ ti.xcom_pull(task_ids='determine_block_range')['end_block'] }}"
        ),
        do_xcom_push=False,
    )

    verify_canonical_chain = BashOperator(
        task_id="verify_canonical_chain",
        bash_command=(
            "/opt/airflow/pipeline-venv/bin/python "
            "/opt/airflow/scripts/verify_canonical_chain.py "
            "--start-block "
            "{{ ti.xcom_pull(task_ids='determine_block_range')['start_block'] }} "
            "--end-block "
            "{{ ti.xcom_pull(task_ids='determine_block_range')['end_block'] }}"
        ),
        do_xcom_push=False,
    )

    range_info >> ingest_blocks
    ingest_blocks >> check_gaps
    check_gaps >> check_completeness
    check_completeness >> verify_canonical_chain

    # ---------------------------------------------------------
    # 4. Build dbt models against PostgreSQL
    # ---------------------------------------------------------

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "cd /opt/airflow/dbt/ethereum_analytics && "
            "/opt/airflow/pipeline-venv/bin/dbt build "
            "--profiles-dir /opt/airflow/dbt_profiles"
        ),
        do_xcom_push=False,
    )

    verify_canonical_chain >> dbt_build

    # ---------------------------------------------------------
    # 5. Determine the next PostgreSQL -> BigQuery sync range
    # ---------------------------------------------------------

    @task(trigger_rule=TriggerRule.NONE_FAILED)
    def determine_cloud_sync_range():

        postgres_hook = PostgresHook(
            postgres_conn_id="ethereum_postgres"
        )

        postgres_checkpoint = postgres_hook.get_first(
            """
            SELECT last_processed_block
            FROM control.pipeline_checkpoints
            WHERE pipeline_name = %s
            """,
            parameters=("ethereum_mainnet",),
        )

        if postgres_checkpoint is None:
            raise ValueError(
                "PostgreSQL ingestion checkpoint not found."
            )

        last_processed_block = int(postgres_checkpoint[0])

        project_id = os.environ.get("GCP_PROJECT_ID")
        location = os.environ.get("GCP_LOCATION")
        dataset = os.environ.get("BIGQUERY_DATASET")

        if not all([project_id, location, dataset]):
            raise ValueError(
                "GCP_PROJECT_ID, GCP_LOCATION, and "
                "BIGQUERY_DATASET must be configured."
            )

        bigquery_hook = BigQueryHook(
            gcp_conn_id="google_cloud_default",
            location=location,
            use_legacy_sql=False,
        )

        client = bigquery_hook.get_client(
            project_id=project_id,
            location=location,
        )

        query = f"""
            SELECT last_synced_block
            FROM `{project_id}.{dataset}.cloud_sync_checkpoints`
            WHERE pipeline_name = @pipeline_name
        """

        from google.cloud import bigquery

        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter(
                    "pipeline_name",
                    "STRING",
                    "ethereum_mainnet",
                )
            ]
        )

        query_job = client.query(
            query,
            job_config=job_config,
            location=location,
        )

        rows = list(query_job.result())

        if len(rows) == 0:
            raise ValueError(
                "BigQuery cloud sync checkpoint not found. "
                "Initialize the checkpoint before syncing."
            )

        if len(rows) > 1:
            raise ValueError(
                "Multiple cloud sync checkpoint rows found "
                "for ethereum_mainnet."
            )

        last_synced_block = int(
            rows[0]["last_synced_block"]
        )

        if last_synced_block > last_processed_block:
            raise RuntimeError(
                "BigQuery checkpoint is ahead of PostgreSQL. "
                "Investigate checkpoint consistency."
            )

        start_block = last_synced_block + 1

        if start_block > last_processed_block:
            raise AirflowSkipException(
                "No new PostgreSQL blocks are available "
                "for cloud synchronization."
            )

        # end_block = min(
        #     last_processed_block,
        #     start_block + 9,
        # )

        # Allow cloud sync to process larger batches
        # so it can catch up with PostgreSQL.
        max_sync_blocks = 100

        end_block = min(
            last_processed_block,
            start_block + max_sync_blocks - 1,
        )

        print(
            f"Next cloud sync range: "
            f"{start_block} to {end_block}"
        )

        return {
            "start_block": start_block,
            "end_block": end_block,
        }

    cloud_range_info = determine_cloud_sync_range()

    # ---------------------------------------------------------
    # 6. Export PostgreSQL batch to Parquet
    # ---------------------------------------------------------

    export_cloud_batch = BashOperator(
        task_id="export_postgres_batch",
        bash_command=(
            "/opt/airflow/pipeline-venv/bin/python "
            "/opt/airflow/scripts/export_postgres_batch.py "
            "--start-block "
            "{{ ti.xcom_pull(task_ids='determine_cloud_sync_range')['start_block'] }} "
            "--end-block "
            "{{ ti.xcom_pull(task_ids='determine_cloud_sync_range')['end_block'] }} "
            "--output-dir /opt/airflow/data/exports "
            "--batch-size 10000"
        ),
        do_xcom_push=False,
    )

    # ---------------------------------------------------------
    # 7. Upload Parquet batch to Google Cloud Storage
    # ---------------------------------------------------------

    upload_cloud_batch = BashOperator(
        task_id="upload_parquet_to_gcs",
        bash_command=(
            "/opt/airflow/pipeline-venv/bin/python "
            "/opt/airflow/scripts/upload_batch_to_gcs.py "
            "--start-block "
            "{{ ti.xcom_pull(task_ids='determine_cloud_sync_range')['start_block'] }} "
            "--end-block "
            "{{ ti.xcom_pull(task_ids='determine_cloud_sync_range')['end_block'] }} "
            "--output-dir /opt/airflow/data/exports"
        ),
        do_xcom_push=False,
    )

    # ---------------------------------------------------------
    # 8. Connect cloud synchronization tasks
    # ---------------------------------------------------------

    cloud_range_info >> export_cloud_batch
    export_cloud_batch >> upload_cloud_batch


    # Wait for the local ingestion/validation path to finish.
    # NONE_FAILED allows cloud catch-up when local tasks are skipped
    # because there are no new finalized Ethereum blocks.
    range_info >> cloud_range_info
    ingest_blocks >> cloud_range_info
    check_gaps >> cloud_range_info
    check_completeness >> cloud_range_info
    verify_canonical_chain >> cloud_range_info


    # ---------------------------------------------------------
    # 9. Load GCS Parquet files into BigQuery staging tables
    # ---------------------------------------------------------

    @task
    def load_gcs_batch_to_bigquery(cloud_range):

        bucket_name = os.environ.get("GCS_BUCKET")
        project_id = os.environ.get("GCP_PROJECT_ID")
        location = os.environ.get("GCP_LOCATION")
        dataset = os.environ.get("BIGQUERY_DATASET")

        if not all([bucket_name, project_id, location, dataset]):
            raise ValueError(
                "GCS_BUCKET, GCP_PROJECT_ID, GCP_LOCATION, "
                "and BIGQUERY_DATASET must be configured."
            )

        start_block = cloud_range["start_block"]
        end_block = cloud_range["end_block"]

        hook = BigQueryHook(
            gcp_conn_id="google_cloud_default",
            location=location,
            use_legacy_sql=False,
        )

        client = hook.get_client(
            project_id=project_id,
            location=location,
        )

        load_results = {}

        for table_name in ("blocks", "transactions", "receipts"):

            object_name = (
                f"ethereum/raw/{table_name}/"
                f"start={start_block}_end={end_block}/"
                f"{table_name}_{start_block}_{end_block}.parquet"
            )

            source_uri = f"gs://{bucket_name}/{object_name}"

            destination_table = (
                f"{project_id}.{dataset}.stg_{table_name}"
            )

            job_config = bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
            )

            print(
                f"Loading {source_uri} into "
                f"{destination_table}"
            )

            load_job = client.load_table_from_uri(
                source_uri,
                destination_table,
                job_config=job_config,
                location=location,
            )

            load_job.result()

            loaded_table = client.get_table(destination_table)

            load_results[table_name] = {
                "destination": destination_table,
                "rows": loaded_table.num_rows,
                "job_id": load_job.job_id,
            }

            print(
                f"{table_name}: "
                f"{loaded_table.num_rows} rows loaded successfully."
            )

        return {
            "start_block": start_block,
            "end_block": end_block,
            "tables": load_results,
        }

    staging_load_result = load_gcs_batch_to_bigquery(
        cloud_range_info
    )

    upload_cloud_batch >> staging_load_result

    # ---------------------------------------------------------
    # 10. Validate BigQuery staging batch
    # ---------------------------------------------------------

    @task
    def validate_staging_batch(staging_result):

        from pathlib import Path

        project_id = os.environ.get("GCP_PROJECT_ID")
        location = os.environ.get("GCP_LOCATION")

        if not project_id or not location:
            raise ValueError(
                "GCP_PROJECT_ID and GCP_LOCATION must be configured."
            )

        sql_file = Path(
            "/opt/airflow/sql/bigquery/002_validate_staging_batch.sql"
        )

        if not sql_file.is_file():
            raise FileNotFoundError(
                f"Staging validation SQL file not found: {sql_file}"
            )

        validation_sql = sql_file.read_text(encoding="utf-8")

        bigquery_hook = BigQueryHook(
            gcp_conn_id="google_cloud_default",
            location=location,
            use_legacy_sql=False,
        )

        client = bigquery_hook.get_client(
            project_id=project_id,
            location=location,
        )

        print(
            "Validating staging batch: "
            f"{staging_result['start_block']} to "
            f"{staging_result['end_block']}"
        )

        query_job = client.query(
            validation_sql,
            location=location,
        )

        rows = list(query_job.result())

        required_checks = (
            "duplicate_blocks",
            "duplicate_transactions",
            "duplicate_receipts",
            "transactions_missing_blocks",
            "receipts_missing_transactions",
        )

        validation_results = {}

        for row in rows:
            check_name = row["validation"]

            if check_name not in required_checks:
                raise RuntimeError(
                    f"Unexpected staging validation check: {check_name}"
                )

            if check_name in validation_results:
                raise RuntimeError(
                    f"Duplicate staging validation result: {check_name}"
                )

            validation_results[check_name] = int(
                row["failures"] or 0
            )

        missing_checks = [
            check
            for check in required_checks
            if check not in validation_results
        ]

        if missing_checks:
            raise RuntimeError(
                "Staging validation SQL is missing expected results: "
                f"{missing_checks}"
            )

        print("Staging validation results:")

        for check, failures_count in validation_results.items():
            print(f"{check}: {failures_count}")

        failures = {
            check: count
            for check, count in validation_results.items()
            if count != 0
        }

        if failures:
            raise RuntimeError(
                f"BigQuery staging validation failed: {failures}"
            )

        print("BigQuery staging validation PASSED.")

        return {
            "start_block": staging_result["start_block"],
            "end_block": staging_result["end_block"],
            "status": "passed",
            "checks": {
                check: int(validation_results[check] or 0)
                for check in required_checks
            },
        }

    staging_validation_result = validate_staging_batch(
        staging_load_result
    )


    # ---------------------------------------------------------
    # 11. Merge validated staging data into BigQuery raw tables
    # ---------------------------------------------------------

    @task
    def merge_bigquery_raw_tables(validation_result):

        from pathlib import Path

        if validation_result.get("status") != "passed":
            raise RuntimeError(
                "Cannot merge raw tables: staging validation failed."
            )

        project_id = os.environ.get("GCP_PROJECT_ID")
        location = os.environ.get("GCP_LOCATION")

        if not project_id or not location:
            raise ValueError(
                "GCP_PROJECT_ID and GCP_LOCATION must be configured."
            )

        sql_file = Path(
            "/opt/airflow/sql/bigquery/003_merge_raw_tables.sql"
        )

        if not sql_file.is_file():
            raise FileNotFoundError(sql_file)

        merge_sql = sql_file.read_text(encoding="utf-8")

        hook = BigQueryHook(
            gcp_conn_id="google_cloud_default",
            location=location,
            use_legacy_sql=False,
        )

        client = hook.get_client(
            project_id=project_id,
            location=location,
        )

        print(
            "Merging raw tables for blocks "
            f"{validation_result['start_block']}–"
            f"{validation_result['end_block']}"
        )

        query_job = client.query(
            merge_sql,
            location=location,
        )

        query_job.result()

        print(f"BigQuery MERGE completed. Job ID: {query_job.job_id}")

        return {
            "start_block": validation_result["start_block"],
            "end_block": validation_result["end_block"],
            "status": "merged",
            "job_id": query_job.job_id,
        }

    merge_result = merge_bigquery_raw_tables(
        staging_validation_result
    )


    # ---------------------------------------------------------
    # 12. Reconcile BigQuery raw tables against staging
    # ---------------------------------------------------------

    @task
    def reconcile_bigquery_raw_batch(merge_result):

        from pathlib import Path

        if merge_result.get("status") != "merged":
            raise RuntimeError(
                "Cannot reconcile: BigQuery MERGE did not succeed."
            )

        project_id = os.environ.get("GCP_PROJECT_ID")
        location = os.environ.get("GCP_LOCATION")

        if not project_id or not location:
            raise ValueError(
                "GCP_PROJECT_ID and GCP_LOCATION must be configured."
            )

        sql_file = Path(
            "/opt/airflow/sql/bigquery/004_reconcile_raw_batch.sql"
        )

        if not sql_file.is_file():
            raise FileNotFoundError(sql_file)

        reconciliation_sql = sql_file.read_text(encoding="utf-8")

        hook = BigQueryHook(
            gcp_conn_id="google_cloud_default",
            location=location,
            use_legacy_sql=False,
        )

        client = hook.get_client(
            project_id=project_id,
            location=location,
        )

        print(
            "Reconciling BigQuery raw tables for blocks "
            f"{merge_result['start_block']}–"
            f"{merge_result['end_block']}"
        )

        query_job = client.query(
            reconciliation_sql,
            location=location,
        )

        rows = list(query_job.result())

        if not rows:
            raise RuntimeError(
                "Reconciliation SQL returned no results."
            )

        expected_tables = {
            "blocks",
            "transactions",
            "receipts",
        }

        required_columns = {
            "table_name",
            "missing_in_raw",
            "extra_in_raw",
            "mismatched_rows",
        }

        reconciliation_results = {}

        for row in rows:
            result = dict(row.items())

            if not required_columns.issubset(result.keys()):
                raise RuntimeError(
                    "Unexpected reconciliation result columns: "
                    f"{list(result.keys())}"
                )

            table_name = str(result["table_name"]).lower()

            if table_name not in expected_tables:
                raise RuntimeError(
                    f"Unexpected reconciliation table: {table_name}"
                )

            if table_name in reconciliation_results:
                raise RuntimeError(
                    f"Duplicate reconciliation result for {table_name}"
                )

            metrics = {
                column: int(result[column] or 0)
                for column in (
                    "missing_in_raw",
                    "extra_in_raw",
                    "mismatched_rows",
                )
            }

            reconciliation_results[table_name] = metrics

            for column, value in metrics.items():
                print(f"{table_name}.{column}: {value}")

        missing_tables = expected_tables - set(
            reconciliation_results.keys()
        )

        if missing_tables:
            raise RuntimeError(
                "Missing reconciliation results for: "
                f"{sorted(missing_tables)}"
            )

        failures = {
            table: metrics
            for table, metrics in reconciliation_results.items()
            if any(value != 0 for value in metrics.values())
        }

        if failures:
            raise RuntimeError(
                f"BigQuery raw reconciliation FAILED: {failures}"
            )

        print("BigQuery raw reconciliation PASSED.")

        return {
            "start_block": merge_result["start_block"],
            "end_block": merge_result["end_block"],
            "status": "reconciled",
            "metrics_checked": 9,
        }

    reconciliation_result = reconcile_bigquery_raw_batch(
        merge_result
    )


    # ---------------------------------------------------------
    # 13. Advance BigQuery cloud sync checkpoint
    # ---------------------------------------------------------

    @task
    def advance_cloud_sync_checkpoint(reconciliation_result):

        if reconciliation_result.get("status") != "reconciled":
            raise RuntimeError(
                "Cannot advance checkpoint: reconciliation did not pass."
            )

        project_id = os.environ.get("GCP_PROJECT_ID")
        location = os.environ.get("GCP_LOCATION")
        dataset = os.environ.get("BIGQUERY_DATASET")

        if not all([project_id, location, dataset]):
            raise ValueError(
                "GCP_PROJECT_ID, GCP_LOCATION, and "
                "BIGQUERY_DATASET must be configured."
            )

        start_block = int(reconciliation_result["start_block"])
        end_block = int(reconciliation_result["end_block"])

        if start_block < 0 or end_block < start_block:
            raise ValueError("Invalid cloud sync block range.")

        checkpoint_table = (
            f"`{project_id}.{dataset}.cloud_sync_checkpoints`"
        )

        checkpoint_sql = f"""
            DECLARE checkpoint_count INT64;
            DECLARE current_checkpoint INT64;

            SET checkpoint_count = (
                SELECT COUNT(*)
                FROM {checkpoint_table}
                WHERE pipeline_name = @pipeline_name
            );

            ASSERT checkpoint_count = 1
                AS 'Expected exactly one cloud checkpoint row';

            SET current_checkpoint = (
                SELECT last_synced_block
                FROM {checkpoint_table}
                WHERE pipeline_name = @pipeline_name
            );

            IF current_checkpoint = @end_block THEN

                ASSERT (
                    SELECT COUNT(*) = 1
                    FROM {checkpoint_table}
                    WHERE
                        pipeline_name = @pipeline_name
                        AND last_synced_block = @end_block
                        AND last_batch_start_block = @start_block
                        AND last_batch_end_block = @end_block
                )
                AS 'Checkpoint is at the batch end but does not match this batch';

                SELECT 'already_advanced' AS checkpoint_status;

            ELSE

                ASSERT current_checkpoint = @expected_previous_block
                    AS 'Cloud checkpoint does not match expected previous block';

                UPDATE {checkpoint_table}
                SET
                    last_synced_block = @end_block,
                    last_batch_start_block = @start_block,
                    last_batch_end_block = @end_block,
                    last_synced_at = CURRENT_TIMESTAMP(),
                    updated_at = CURRENT_TIMESTAMP()
                WHERE
                    pipeline_name = @pipeline_name
                    AND last_synced_block = @expected_previous_block;

                ASSERT @@row_count = 1
                    AS 'Cloud checkpoint update did not affect exactly one row';

                SELECT 'advanced' AS checkpoint_status;

            END IF;
        """

        hook = BigQueryHook(
            gcp_conn_id="google_cloud_default",
            location=location,
            use_legacy_sql=False,
        )

        client = hook.get_client(
            project_id=project_id,
            location=location,
        )

        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter(
                    "pipeline_name", "STRING", "ethereum_mainnet"
                ),
                bigquery.ScalarQueryParameter(
                    "start_block", "INT64", start_block
                ),
                bigquery.ScalarQueryParameter(
                    "end_block", "INT64", end_block
                ),
                bigquery.ScalarQueryParameter(
                    "expected_previous_block",
                    "INT64",
                    start_block - 1,
                ),
            ]
        )

        print(
            f"Advancing cloud checkpoint for "
            f"{start_block}–{end_block}"
        )

        query_job = client.query(
            checkpoint_sql,
            job_config=job_config,
            location=location,
        )

        result_rows = list(query_job.result())

        if not result_rows:
            raise RuntimeError(
                "Checkpoint operation returned no status."
            )

        checkpoint_status = result_rows[0]["checkpoint_status"]

        print(f"Cloud checkpoint status: {checkpoint_status}")
        print(f"BigQuery job ID: {query_job.job_id}")

        return {
            "start_block": start_block,
            "end_block": end_block,
            "status": checkpoint_status,
            "job_id": query_job.job_id,
        }

    checkpoint_result = advance_cloud_sync_checkpoint(
        reconciliation_result
    )

ethereum_incremental_ingestion()
