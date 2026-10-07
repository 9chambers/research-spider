# Research Spider in a container: monitor by default; any `spider` command via `docker compose run spider ...`.
FROM python:3.13-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 SPIDER_CHROMIUM=/usr/bin/chromium
RUN apt-get update && apt-get install -y --no-install-recommends chromium gnupg ca-certificates \
    && rm -rf /var/lib/apt/lists/* && useradd -m -u 1000 spider
WORKDIR /app
COPY requirements.txt requirements-extra.txt ./
RUN pip install --no-cache-dir -r requirements.txt -r requirements-extra.txt
COPY --chown=spider:spider . .
USER spider
EXPOSE 8765
HEALTHCHECK --interval=30s --timeout=5s CMD python -c "import urllib.request,sys; urllib.request.urlopen('http://127.0.0.1:8765/healthz', timeout=3)" || exit 1
STOPSIGNAL SIGTERM
ENTRYPOINT ["python", "cli.py"]
CMD ["monitor", "--fg"]
