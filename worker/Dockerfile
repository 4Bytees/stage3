# Build from the repository root:  docker build -f worker/Dockerfile -t 4bytees/worker .
FROM maven:3.9.6-eclipse-temurin-17 AS build
WORKDIR /app
COPY . .
RUN mvn -q -pl worker -am clean package -DskipTests

FROM eclipse-temurin:17-jre-jammy
WORKDIR /app
RUN groupadd -r appgroup && useradd -r -g appgroup -d /app -s /sbin/nologin appuser \
 && mkdir -p /data && chown -R appuser:appgroup /data /app
COPY --from=build --chown=appuser:appgroup /app/worker/target/worker.jar app.jar
USER appuser
# 7000 = HTTP API, 5701 = Hazelcast member port
EXPOSE 7000 5701
ENV JAVA_OPTS="-Dfile.encoding=UTF-8" JVM_MAX_HEAP="512m" \
    SQLITE_DB_PATH="/data/index.db" DATALAKE_PATH="/data/datalake"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -Xmx$JVM_MAX_HEAP -jar app.jar"]
