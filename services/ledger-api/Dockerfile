# ledger-api's Compose image (D-167): the jar built on the host (.\mvnw.cmd -DskipTests package, run by
# scripts\compose-build.ps1) on a pinned JRE. Base tag pinned like D-027; upgrades are explicit PRs.
FROM eclipse-temurin:21.0.13.1_2-jre-resolute

RUN groupadd --system ledger && useradd --system --gid ledger --no-create-home --shell /usr/sbin/nologin ledger
WORKDIR /app
COPY target/ledger-api-0.0.1-SNAPSHOT.jar /app/ledger-api.jar

# Last, so a new sha rebuilds only this layer. Empty (a dirty tree) logs version "unknown" plus version_unknown
# {reason: unset} (D-156).
ARG GIT_SHA=""
ENV GIT_SHA=${GIT_SHA}

USER ledger
# 8080 the API (published on 127.0.0.1 only, D-029); 8081 the management port (not published, D-160).
EXPOSE 8080 8081
# Exec form: java is PID 1 and receives SIGTERM, so Spring's graceful shutdown runs (D-167).
ENTRYPOINT ["java", "-jar", "/app/ledger-api.jar"]
