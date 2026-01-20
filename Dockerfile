# Stage 1: build (uses Maven to compile + collect runtime deps)
FROM maven:3.9.6-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
RUN --mount=type=cache,target=/root/.m2 mvn -B -DskipTests dependency:go-offline
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B -DskipTests package dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=target/lib

# Stage 2: runtime
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /app/target/vertx-practice-1.0-SNAPSHOT.jar ./app.jar
COPY --from=build /app/target/lib ./lib

ENV HTTP_PORT=8888
ENV KAFKA_BOOTSTRAP_SERVERS=localhost:9092
ENV JDBC_URL=jdbc:h2:mem:vertx;DB_CLOSE_DELAY=-1
ENV JDBC_USER=sa
ENV JDBC_PASSWORD=
ENV JDBC_POOL_SIZE=8

EXPOSE 8888

# Start Vert.x Launcher pointing at the verticle
ENTRYPOINT ["java", "-cp", "app.jar:lib/*", "io.vertx.core.Launcher", "run", "com.ram.vertx.MainVerticle"]
