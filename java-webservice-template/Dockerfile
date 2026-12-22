# syntax=docker/dockerfile:1
FROM eclipse-temurin:25.0.5.1_2-jdk@sha256:ce2ef9d2d67a68de5e196d4de9d743327c44a10b57fe02ec39f572c652cacfd3 AS build
WORKDIR /build
COPY .mvn ./.mvn
COPY mvnw pom.xml ./
# The Maven repository is a BuildKit cache mount, so dependencies download once and a
# failed download fails the build here instead of being masked.
RUN --mount=type=cache,target=/root/.m2 chmod +x mvnw && ./mvnw -q -B dependency:resolve
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 ./mvnw -q -B -DskipTests package

# Demo publisher for docker compose (`target: publisher`). It lives in the test sources
# so it never ships in the application jar; it runs from compiled test classes.
FROM build AS publisher
RUN --mount=type=cache,target=/root/.m2 ./mvnw -q -B -DskipTests test-compile dependency:build-classpath \
      -Dmdep.outputFile=target/classpath.txt -Dmdep.includeScope=test
USER 10001
ENV JAVA_TOOL_OPTIONS="--add-opens=java.base/java.nio=ALL-UNNAMED --enable-native-access=ALL-UNNAMED --sun-misc-unsafe-memory-access=allow"
CMD ["sh", "-c", "exec java -cp target/classes:target/test-classes:$(cat target/classpath.txt) com.example.template.publisher.ExampleSolacePublisher"]

FROM eclipse-temurin:25.0.5.1_2-jre@sha256:daac5882d913911e9e6a8636545b89fa774963a97a2f18f57825d288246ff15a
WORKDIR /app
# curl backs the HEALTHCHECK; it is not in the base JRE image.
# The base digest still ships glibc (CVE-2026-136270) and shadow (CVE-2026-150246) packages
# with fixed updates; drop the pins once it includes them. pebble is unused here and carries
# Go stdlib CVEs, so it is removed.
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && apt-get install -y --no-install-recommends --only-upgrade \
        libc-bin=2.43-2ubuntu2.8 libc6=2.43-2ubuntu2.8 \
        login.defs=1:4.17.4-2ubuntu3.2 passwd=1:4.17.4-2ubuntu3.2 \
    && rm -rf /var/lib/apt/lists/* /usr/bin/pebble
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin app
# target/app.jar is the runnable fat jar (finalName=app); original-app.jar is the thin jar.
COPY --from=build /build/target/app.jar app.jar
ENV MICRONAUT_ENVIRONMENTS=docker
# Arrow needs direct nio access. Heap is sized from the container memory limit, and an
# OutOfMemoryError exits so the orchestrator restarts the container.
ENV JAVA_TOOL_OPTIONS="--add-opens=java.base/java.nio=ALL-UNNAMED --enable-native-access=ALL-UNNAMED --sun-misc-unsafe-memory-access=allow -XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
# The TLS keystore is not baked in: mount one at /app/certs/keystore.p12 (compose
# generates a self-signed dev keystore into a volume).
USER 10001
EXPOSE 8443
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=6 \
  CMD curl -fsk https://localhost:8443/health/live || exit 1
CMD ["java", "-jar", "app.jar"]
