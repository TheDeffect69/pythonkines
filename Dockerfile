FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN apt-get update \
    && apt-get install --no-install-recommends --yes ansible-core ca-certificates gosu openssh-client openssl sshpass \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 lab \
    && useradd --uid 10001 --gid lab --create-home --shell /usr/sbin/nologin lab

COPY --chown=lab:lab *.py ./
COPY --chown=lab:lab migrations ./migrations
COPY --chown=lab:lab ui ./ui
COPY --chown=lab:lab ansible ./ansible
COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh

RUN sed -i 's/\r$//' /usr/local/bin/docker-entrypoint.sh \
    && chmod 0755 /usr/local/bin/docker-entrypoint.sh

VOLUME ["/data"]
EXPOSE 8443

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=5 \
    CMD ["python", "-c", "import ssl,urllib.request; urllib.request.urlopen('https://127.0.0.1:8443/', context=ssl._create_unverified_context(), timeout=2).read(1)"]

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
