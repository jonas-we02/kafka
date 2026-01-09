# Multi-stage build for producer
# Stage 1: Install uv and sync dependencies
FROM python:3.12-slim AS deps
WORKDIR /app

# Install uv
RUN pip install --no-cache-dir uv

# Copy pyproject.toml and sync dependencies (without installing the project)
COPY pyproject.toml ./
RUN uv sync --no-install-project

# Stage 2: Copy .venv to final image
FROM python:3.12-slim
WORKDIR /app

# Install uv in final image
RUN pip install --no-cache-dir uv

# Copy virtual environment and files from deps stage
COPY --from=deps /app/.venv /app/.venv
COPY pyproject.toml ./
COPY producer.py ./

# Run using uv run (uv handles the venv automatically)
CMD ["uv", "run", "python", "producer.py"]

