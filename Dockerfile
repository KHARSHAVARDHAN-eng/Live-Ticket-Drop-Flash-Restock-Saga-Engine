# syntax=docker/dockerfile:1.7

# ---- Stage 1: Build ----
FROM eclipse-temurin:21-jdk-alpine AS builder

WORKDIR /workspace

# Copy Maven wrapper and POM first for dependency layer caching
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
RUN --mount=type=cache,target=/root/.m2 \
    chmod +x mvnw && ./mvnw -B dependency:resolve

# Copy static analysis configuration and source code
COPY config/ config/
COPY src/ src/

RUN --mount=type=cache,target=/root/.m2 \
    ./mvnw -B clean package -DskipTests

# ---- Stage 2: Runtime ----
FROM eclipse-temurin:21-jre-alpine AS runtime

RUN apk add --no-cache curl \
    && addgroup -S ticketdrop \
    && adduser -S -G ticketdrop ticketdrop

WORKDIR /app

COPY --from=builder --chown=ticketdrop:ticketdrop /workspace/target/ticket-drop-saga-engine.jar /app/app.jar

USER ticketdrop:ticketdrop

EXPOSE 8081

ENV SERVER_PORT=8081 \
    JAVA_OPTS="-XX:MaxRAMPercentage=75.0 -XX:+UseZGC -XX:+ZGenerational"

HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=3 \
    CMD curl -fsS "http://127.0.0.1:${SERVER_PORT}/healthz" || exit 1

ENTRYPOINT ["sh", "-c", "exec java ${JAVA_OPTS} -jar /app/app.jar"]
