# Analytics 2.0.0: MySQL-only runtime; test/source-conversion tooling is not copied.
ARG RUNTIME_BASE=eclipse-temurin:17-jre-jammy@sha256:fd8fcfc0a08450cb9989b780d5c2d4e62d10d94bb7a0624e41d5431dc09fbaf9
FROM ${RUNTIME_BASE}
ARG VCS_REF=unrecorded
LABEL org.opencontainers.image.source="https://github.com/ayoub-hamroudi/MSOA-E-Commerce-Analytics" \
      org.opencontainers.image.version="2.0.0" \
      org.opencontainers.image.revision="${VCS_REF}"
RUN if ! command -v curl >/dev/null; then apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*; fi \
    && if ! getent group 10001 >/dev/null; then groupadd --gid 10001 analytics; fi \
    && if ! getent passwd 10001 >/dev/null; then useradd --uid 10001 --gid 10001 --no-create-home analytics; fi
WORKDIR /app
COPY --chown=10001:10001 target/analytics-service-2.0.0.jar analytics-service.jar
USER 10001:10001
ENV SPRING_PROFILES_ACTIVE=mysql SERVER_ADDRESS=0.0.0.0
EXPOSE 8087
HEALTHCHECK --start-period=45s --interval=15s --timeout=8s --retries=6 CMD curl --fail --silent http://127.0.0.1:8087/analytics/health > /dev/null || exit 1
ENTRYPOINT ["java","-XX:MaxRAMPercentage=65.0","-XX:ActiveProcessorCount=2","-jar","/app/analytics-service.jar"]
