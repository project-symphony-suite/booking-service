FROM maven:3.10.3-eclipse-temurin-21 AS build
WORKDIR /workspace
COPY pom.xml .
COPY config ./config
COPY src ./src
RUN --mount=type=secret,id=maven_settings,target=/root/.m2/settings.xml mvn -q -DskipTests package

FROM eclipse-temurin:21-jre-alpine
RUN apk upgrade --no-cache
WORKDIR /app
COPY --from=build /workspace/target/booking-service-0.1.0-SNAPSHOT.jar /app/booking-service.jar
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/booking-service.jar"]
