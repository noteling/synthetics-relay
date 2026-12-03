# synthetics-relay: one container, one /data volume, HTTP on 8080 behind a TLS-terminating proxy.
# serve refuses to start unless RELAY_PUBLIC_URL (or --public-url) is https://; message bodies travel only over TLS.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --require-hashes --only-binary=:all: -r /app/requirements.txt
COPY relay /app/relay

RUN useradd --system --uid 10001 --home-dir /nonexistent --shell /usr/sbin/nologin relay \
    && mkdir /data && chown relay /data && chmod 700 /data
USER 10001
VOLUME ["/data"]
EXPOSE 8080

ENTRYPOINT ["python", "-m", "relay", "--data", "/data"]
CMD ["serve", "--host", "0.0.0.0", "--port", "8080"]
