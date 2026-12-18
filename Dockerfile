# ---- build stage: compile the jar with the Maven wrapper ----
FROM eclipse-temurin:17-jdk AS build
WORKDIR /src
COPY .mvn .mvn
COPY mvnw pom.xml ./
# Download dependencies in their own layer, so code changes don't re-download them.
RUN ./mvnw -B -q dependency:go-offline
COPY src src
RUN ./mvnw -B -q package -DskipTests && cp target/llmgate-*.jar /app.jar

# ---- run stage: small JRE image, non-root user ----
FROM eclipse-temurin:17-jre
RUN useradd --system --uid 1001 llmgate
USER llmgate
COPY --from=build /app.jar /app/app.jar
EXPOSE 8080
# G1 must be asked for: below 2 GB of memory Java picks the serial collector, whose pauses show up as slow requests.
# 60%: the rest is for network buffers, threads and code, which live outside the heap.
ENTRYPOINT ["java", "-XX:+UseG1GC", "-XX:MaxGCPauseMillis=50", "-XX:MaxRAMPercentage=60", "-jar", "/app/app.jar"]
