FROM python:3.11-slim

WORKDIR /app

COPY src ./src
COPY tests ./tests
COPY docs ./docs
COPY pyproject.toml README.md ./

ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1

# File-backed SQLite WAL database so valve projection and pending fragment
# progress survive container restarts; mount the dryer-data volume at /app/data.
RUN mkdir -p /app/data
EXPOSE 8000

CMD ["python3", "-m", "gypsum_tunnel_align.cli", "serve", "--host", "0.0.0.0", "--port", "8000", "--db", "/app/data/dryer.db"]
