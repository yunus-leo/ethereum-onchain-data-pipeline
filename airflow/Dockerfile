FROM apache/airflow:3.4.0-python3.13

USER airflow

WORKDIR /opt/airflow

# Copy existing pipeline dependency definitions.
COPY --chown=airflow:root requirements.txt /tmp/pipeline-requirements.txt
COPY --chown=airflow:root requirements-dbt.txt /tmp/dbt-requirements.txt

# Create an isolated Python environment for the pipeline and dbt.
# Airflow's own Python environment remains untouched.
RUN python -m venv /opt/airflow/pipeline-venv \
    && /opt/airflow/pipeline-venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/airflow/pipeline-venv/bin/pip install --no-cache-dir -r /tmp/pipeline-requirements.txt \
    && /opt/airflow/pipeline-venv/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt

# Copy the existing Ethereum pipeline project.
COPY --chown=airflow:root pyproject.toml README.md ./
COPY --chown=airflow:root src/ ./src/
COPY --chown=airflow:root scripts/ ./scripts/

# Copy the existing dbt project.
COPY --chown=airflow:root dbt/ ./dbt/

# Install the existing Python package without changing dependencies.
RUN /opt/airflow/pipeline-venv/bin/pip install --no-cache-dir --no-deps . \
    && /opt/airflow/pipeline-venv/bin/pip check
