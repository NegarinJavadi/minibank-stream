ARG PYTHON_BASE_IMAGE=public.ecr.aws/docker/library/python:3.12-slim-bookworm
ARG KAFKA_BASE_IMAGE=apache/kafka:4.3.2

FROM ${PYTHON_BASE_IMAGE} AS download
RUN python - <<'PY'
from pathlib import Path
from shutil import copyfileobj
from tempfile import TemporaryFile
from urllib.request import urlopen
from zipfile import ZipFile

version = "16.0.1"
url = (
    "https://api.hub.confluent.io/api/plugins/confluentinc/kafka-connect-elasticsearch"
    f"/versions/{version}/archive"
)
plugins = Path("/plugins")
with TemporaryFile() as archive, urlopen(url, timeout=60) as response:
    copyfileobj(response, archive)
    with ZipFile(archive) as connector:
        connector.extractall(plugins)
if not any(plugins.rglob(f"kafka-connect-elasticsearch-{version}.jar")):
    raise SystemExit("Connector archive is missing the expected Elasticsearch plugin JAR")
PY

FROM ${KAFKA_BASE_IMAGE}
COPY --from=download /plugins/ /opt/kafka/plugins/
COPY --chmod=0444 worker.properties /opt/kafka/config/minibank-search.properties
EXPOSE 8083
ENTRYPOINT ["/opt/kafka/bin/connect-distributed.sh"]
CMD ["/opt/kafka/config/minibank-search.properties"]
