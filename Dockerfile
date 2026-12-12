# pprof 多实例性能差分工作台 — stdlib-only Python service.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PPROF_FIXTURES_DIR=/app/fixtures

WORKDIR /app

# Application code and the fixture generator (stdlib only; no pip deps).
COPY app ./app
COPY scripts ./scripts

# Build the canonical fixture corpus inside the image (legal recursive/inline
# + demo diff pair + every malformed class + the ~32 MiB memory probe package).
RUN python scripts/make_fixtures.py --out /app/fixtures \
    && chmod -R a+rX /app/fixtures

# Run as an unprivileged user; upload spooling uses /tmp (writable).
RUN useradd --create-home --uid 10001 workbench \
    && chown -R workbench:workbench /app
USER workbench

EXPOSE 8080

# Smoke-check the HTTP API via the stdlib (no curl in slim image).
HEALTHCHECK --interval=15s --timeout=6s --start-period=20s --retries=5 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/api/health', timeout=5).status == 200 else 1)"

CMD ["python", "-m", "app.server", "--host", "0.0.0.0", "--port", "8080"]
