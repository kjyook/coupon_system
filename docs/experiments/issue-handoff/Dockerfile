FROM coupon-it-handoff-1212-base AS base
FROM gradle:8.14.3-jdk17 AS compiler
COPY --from=base /app/lib /deps
WORKDIR /probe
COPY coupon coupon
RUN javac --release 17 -proc:none -cp '/deps/*' -d /tmp/classes coupon/worker/*.java coupon/service/*.java
FROM base
COPY --from=compiler /tmp/classes /probe
ENTRYPOINT ["java","-cp","/probe:/app/lib/*","coupon.worker.HandoffProbe"]
