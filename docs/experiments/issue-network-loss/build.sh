#!/bin/sh
set -eu
lab=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$lab/../../.." && pwd)
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage/coupon/service" "$stage/coupon/worker"
cp "$root/src/main/java/coupon/worker/RingIssueConsumer.java" "$root/src/main/java/coupon/worker/IssueDispatcher.java" "$lab/SplitProbe.java" "$stage/coupon/worker/"
cp "$root/src/main/java/coupon/service/IssueDecisionService.java" "$stage/coupon/service/"
(cd "$stage" && patch -p1 < "$lab/probe.patch")
docker build -t coupon-it-split-base "$root"
docker build -f "$lab/Dockerfile" -t coupon-it-split-worker "$stage"
