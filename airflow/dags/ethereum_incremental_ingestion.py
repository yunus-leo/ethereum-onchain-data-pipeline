from datetime import datetime, timedelta, timezone
import os

from airflow.sdk.exceptions import AirflowSkipException
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task


@dag(
    dag_id="ethereum_incremental_ingestion",
    description="Incrementally ingest finalized Ethereum blocks, validate data, and build dbt models",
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
    tags=["ethereum", "ingestion", "dbt"],
)
def ethereum_incremental_ingestion():

    @task
    def determine_block_range():

        import requests

        from ethereum_pipeline.rpc import rpc_call

        # Read the latest successfully processed block.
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

        # Retrieve the finalized Ethereum block using the
        # existing RPC retry implementation.
        rpc_url = os.environ.get("ETHEREUM_RPC_URL")

        if not rpc_url:
            raise ValueError("ETHEREUM_RPC_URL is not configured.")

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

        # Nothing new to ingest.
        if start_block > finalized_height:
            raise AirflowSkipException(
                "No new finalized Ethereum blocks are available."
            )

        # Existing ingestion CLI supports a maximum of 10 blocks.
        end_block = min(
            finalized_height,
            start_block + 9,
        )

        print(f"Last processed block: {last_processed_block}")
        print(f"Finalized block height: {finalized_height}")
        print(f"Next ingestion range: {start_block} - {end_block}")

        return {
            "start_block": start_block,
            "end_block": end_block,
        }

    range_info = determine_block_range()

    ingest_blocks = BashOperator(
        task_id="ingest_ethereum_blocks",
        bash_command=(
            "set -euo pipefail\n"
            "/opt/airflow/pipeline-venv/bin/python "
            "/opt/airflow/scripts/load_block_data.py "
            "--start-block "
            "{{ ti.xcom_pull(task_ids='determine_block_range')['start_block'] }} "
            "--end-block "
            "{{ ti.xcom_pull(task_ids='determine_block_range')['end_block'] }}"
        ),
        do_xcom_push=False,
    )

    check_gaps = BashOperator(
        task_id="check_block_gaps",
        bash_command=(
            "set -euo pipefail\n"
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
            "set -euo pipefail\n"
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
            "set -euo pipefail\n"
            "/opt/airflow/pipeline-venv/bin/python "
            "/opt/airflow/scripts/verify_canonical_chain.py "
            "--start-block "
            "{{ ti.xcom_pull(task_ids='determine_block_range')['start_block'] }} "
            "--end-block "
            "{{ ti.xcom_pull(task_ids='determine_block_range')['end_block'] }}"
        ),
        do_xcom_push=False,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "set -euo pipefail\n"
            "/opt/airflow/pipeline-venv/bin/dbt build "
            "--project-dir /opt/airflow/dbt/ethereum_analytics "
            "--profiles-dir /opt/airflow/dbt_profiles"
        ),
        do_xcom_push=False,
    )

    # Define execution order.
    range_info >> ingest_blocks
    ingest_blocks >> check_gaps
    check_gaps >> check_completeness
    check_completeness >> verify_canonical_chain
    verify_canonical_chain >> dbt_build


ethereum_incremental_ingestion()
