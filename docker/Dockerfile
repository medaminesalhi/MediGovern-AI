
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app/src

WORKDIR /app

COPY requirements.txt ./requirements.txt

RUN python -m pip install --no-cache-dir \
    -r requirements.txt

COPY src/ ./src/

RUN groupadd --gid 1000 medigovern \
    && useradd --uid 1000 \
       --gid medigovern \
       --create-home medigovern \
    && mkdir -p /app/data /app/reports \
    && chown -R medigovern:medigovern /app

USER medigovern

CMD ["python", "-m", "medigovern.cli", "--help"]
