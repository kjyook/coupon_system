FROM gradle:8.14.3-jdk17 AS build
WORKDIR /project
COPY settings.gradle build.gradle ./
COPY src/ src/
RUN --mount=type=cache,id=coupon-gradle-runtime,target=/home/gradle/.gradle,sharing=locked,uid=1000,gid=1000 gradle --no-daemon --max-workers=3 installDist

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /project/build/install/coupon-system/ ./
USER 10001
ENTRYPOINT ["/app/bin/coupon-system"]
