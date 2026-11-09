FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

# Copy dependency definitions.
COPY requirements.txt pyproject.toml README.md ./

# Copy the Python package.
COPY src/ ./src/

# Install pinned dependencies and the project package.
RUN python -m pip install --no-cache-dir --upgrade pip \
    && python -m pip install --no-cache-dir -r requirements.txt \
    && python -m pip install --no-cache-dir --no-deps .

# Copy executable pipeline scripts.
COPY scripts/ ./scripts/

# Run the application as a non-root user.
RUN useradd --create-home --shell /usr/sbin/nologin appuser \
    && chown -R appuser:appuser /app

USER appuser

# Allow different pipeline scripts to be executed.
ENTRYPOINT ["python"]

# Default application command.
CMD ["scripts/load_block_data.py"]
