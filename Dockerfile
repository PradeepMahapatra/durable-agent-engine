# Stage 1 (build): install the dependencies into a virtualenv. pip and its caches stay here.
FROM python:3.13-slim AS build
WORKDIR /app
RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH
COPY pyproject.toml ./
COPY durable_engine ./durable_engine
# Editable install: migrate.py finds migrations/ next to the package, so the code stays in /app.
RUN pip install --no-cache-dir -e ".[gemini]"

# Stage 2 (runtime): only the virtualenv and the source, run by a user that is not root.
FROM python:3.13-slim
RUN useradd --uid 10001 --no-create-home app
COPY --from=build /opt/venv /opt/venv
WORKDIR /app
COPY durable_engine ./durable_engine
COPY migrations ./migrations
COPY examples ./examples
ENV PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1
USER app
EXPOSE 8000
# The API by default; docker-compose.yml runs workers and migrations with other commands.
CMD ["uvicorn", "durable_engine.api:app", "--host", "0.0.0.0", "--port", "8000"]
