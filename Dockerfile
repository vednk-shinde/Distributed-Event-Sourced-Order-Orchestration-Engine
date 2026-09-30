# --- Build stage ---
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B package -DskipTests

# --- Runtime stage ---
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=build /app/target/event-sourcing-engine.jar app.jar
# Default: the dependency-free core demo. Override the command to run the
# Kafka demo, e.g. `docker compose run --rm engine kafka` (see docker-compose.yml).
ENTRYPOINT ["java", "-cp", "app.jar"]
CMD ["com.example.eventsourcing.Main"]
