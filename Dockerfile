# The `metron` CLI with the assets of this repository. Published tables go to METRON_ROOT, the
# only place it writes to besides /tmp.
FROM python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14
COPY pyproject.toml README.md LICENSE /src/
COPY src /src/src
# The extras are the object store and the event stream; pip only warns while a version has none.
RUN pip install --no-cache-dir '/src[s3,nats,server]' duckdb==2.0.1 && rm -rf /src
# For the Python code of packs. The lists of apt stay out of the image.
RUN --mount=type=tmpfs,target=/var/lib/apt/lists --mount=type=tmpfs,target=/var/cache/apt \
    apt-get update -qq && apt-get install -y -qq --no-install-recommends bubblewrap
# For METRON_DUCKLAKE=on: DuckDB would download them at the first use.
ENV METRON_DUCKDB_EXTENSIONS=/opt/metron/extensions
RUN python -c "from metron import ducklake; ducklake.connect()"
COPY assets /opt/metron/assets
COPY consumers /opt/metron/consumers
RUN groupadd --gid 1000 metron && useradd --uid 1000 --gid 1000 --home-dir /tmp --no-create-home metron \
    && install -d -o metron -g metron /state
ENV METRON_ROOT=/state METRON_ASSETS=/opt/metron/assets PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 1000:1000
CMD ["metron", "list"]
