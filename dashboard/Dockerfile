# Multi-stage build for dashboard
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
COPY dashboard.py ./

# Expose Streamlit port
EXPOSE 8501

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD uv run python -c "import streamlit; import confluent_kafka" || exit 1

# Run Streamlit using uv run
CMD ["uv", "run", "streamlit", "run", "dashboard.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true"]

