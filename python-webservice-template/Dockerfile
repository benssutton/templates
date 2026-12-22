# Python 3.15: the version CI tests the service against (.github/workflows/service-python.yml).
FROM python:3.15.1-slim@sha256:533b0b2f9b5d46fd097091cf826f27902f1d6c3bca714b6dc74551356aa97a51
WORKDIR /app
# The latest base digest still ships packages with fixed Debian security updates:
# libzstd1 1.5.7+dfsg-1 (CVE-2026-124851) and apt/libapt-pkg7.0 3.0.3 (CVE-2026-109518).
# Also glibc (CVE-2026-136270), shadow (CVE-2026-150246) and zlib (CVE-2026-85091).
# Drop each pin once a base digest includes the fixed package.
RUN apt-get update \
    && apt-get install -y --no-install-recommends --only-upgrade \
        libzstd1=1.5.7+dfsg-1+deb13u1 apt=3.0.4 libapt-pkg7.0=3.0.4 \
        libc-bin=2.41-12+deb13u6 libc6=2.41-12+deb13u6 \
        login.defs=1:4.17.5-0+deb13u1 passwd=1:4.17.5-0+deb13u1 \
        zlib1g=1:1.3.dfsg+really1.3.1-1+deb13u1 \
    && rm -rf /var/lib/apt/lists/*
# The base image's pip 26.2.2 vendors msgpack 1.1.2 and urllib3 2.7.0 (CVE-2026-114613,
# CVE-2026-97687, CVE-2026-97689); pip 26.3 vendors fixed versions.
RUN pip install --no-cache-dir --root-user-action=ignore pip==26.3
# Exact versions: requirements.txt is the lock compiled from requirements.in; test
# and lint tooling lives in requirements-dev.txt and never enters the image.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin app
COPY . .
USER 10001
# Unprivileged port inside the container; compose publishes it as 443. TLS
# material is mounted at runtime (./certs in compose), never baked into a layer.
ENV SERVER_PORT=8443
EXPOSE 8443
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=6 \
    CMD ["python", "-c", "import ssl, urllib.request; urllib.request.urlopen('https://localhost:8443/health/live', context=ssl._create_unverified_context(), timeout=4)"]
CMD ["python", "main.py"]
