# Uses the Docker Engine bundled BuildKit frontend.
FROM maven:3.10.0-eclipse-temurin-17@sha256:7d92f4b97ceca94699c70dfe41e186115de1a9e34dd50413ab3f96ce32bc60ec AS build
WORKDIR /build
COPY pom.xml ./
RUN --mount=type=cache,target=/root/.m2 mvn --batch-mode --no-transfer-progress dependency:go-offline
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn --batch-mode --no-transfer-progress -DskipTests package

FROM eclipse-temurin:17-jre-jammy@sha256:fd8fcfc0a08450cb9989b780d5c2d4e62d10d94bb7a0624e41d5431dc09fbaf9
RUN apt-get update && apt-get install -y --no-install-recommends curl     && rm -rf /var/lib/apt/lists/*     && groupadd --gid 10001 analytics     && useradd --uid 10001 --gid analytics --no-create-home --shell /usr/sbin/nologin analytics     && mkdir -p /app/data && chown -R analytics:analytics /app
WORKDIR /app
COPY --from=build --chown=analytics:analytics /build/target/analytics-service-0.0.1-SNAPSHOT.jar /app/analytics-service.jar
ENV SERVER_ADDRESS=0.0.0.0 ANALYTICS_PORT=8087 ANALYTICS_DATABASE_URL=jdbc:sqlite:/app/data/analytics.db
USER 10001:10001
EXPOSE 8087
VOLUME ["/app/data"]
HEALTHCHECK --start-period=45s --interval=15s --timeout=3s --retries=6     CMD curl --fail --silent --show-error "http://127.0.0.1:${ANALYTICS_PORT:-8087}/analytics/status" > /dev/null || exit 1
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=65.0", "-XX:ActiveProcessorCount=2", "-jar", "/app/analytics-service.jar"]
