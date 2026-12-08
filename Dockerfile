# Two targets from one file:
#   app      - the engine only (what would ship to production)
#   harness  - engine + harness + tests (mock payment, load, chaos, invariant checker)

FROM python:3.12-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /srv
RUN groupadd --system app && useradd --system --gid app --home /srv app

FROM base AS app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY app ./app
USER app
EXPOSE 8000
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=5 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/readyz', timeout=2).status == 200 else 1)"
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--timeout-graceful-shutdown", "10", "--no-access-log"]

FROM base AS harness
COPY requirements.txt requirements-dev.txt ./
RUN pip install -r requirements-dev.txt
COPY app ./app
COPY harness ./harness
COPY tests ./tests
COPY pyproject.toml ./
RUN mkdir -p /srv/harness/out && chown -R app:app /srv/harness/out
USER app
CMD ["python", "-m", "harness.run_dod", "--help"]
