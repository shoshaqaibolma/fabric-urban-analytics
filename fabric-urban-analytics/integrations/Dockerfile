# Image for the external integrations (weather -> TimescaleDB sync job, Telegram DQ bot).
# Build from the repository root:  docker build -f integrations/Dockerfile -t urban-integrations .
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install ".[weather-sync,dq-bot]" && useradd --create-home app && mkdir -p /data && chown app /data
USER app

# UA_ENV selects conf/environments/<env>.yml (dev/prod read OneLake with the service principal)
ENV UA_ENV=dev DQ_STATE_FILE=/data/dq_bot_state.json
CMD ["ua-weather-sync"]
