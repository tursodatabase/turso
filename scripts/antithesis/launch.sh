#!/bin/sh

BRANCH=$(git rev-parse --abbrev-ref HEAD)
COMMIT=$(git rev-parse --short HEAD)
# The tag that the publish scripts gave to the images.
TAG=${ANTITHESIS_IMAGE_TAG:-antithesis-latest}

if [ "$ANTITHESIS_TRIGGER" = "workflow_dispatch" ]; then
  TEST_TYPE="manual test"
else
  TEST_TYPE="scheduled test"
fi

RECIPIENTS=""
if [ "$NOTIFY_EVERYONE" = "true" ] && [ -n "$ANTITHESIS_EMAIL" ]; then
  RECIPIENTS="$ANTITHESIS_EMAIL"
fi
if [ -n "$NOTIFY_EMAIL" ]; then
  RECIPIENTS="${RECIPIENTS:+$RECIPIENTS;}$NOTIFY_EMAIL"
fi

REPORT_RECIPIENTS=""
if [ -n "$RECIPIENTS" ]; then
  REPORT_RECIPIENTS=",
      \"antithesis.report.recipients\":\"$RECIPIENTS\""
fi

curl --fail -u "$ANTITHESIS_USER:$ANTITHESIS_PASSWD" \
  -X POST https://$ANTITHESIS_TENANT.antithesis.com/api/v1/launch/limbo \
  -d "{\"params\": { \"antithesis.description\":\"$TEST_TYPE on $BRANCH @ $COMMIT\",
      \"custom.duration\":\"4\",
      \"custom.disk_fault_crash\":\"true\",
      \"custom.disk_fault_eio\":\"true\",
      \"custom.disk_fault_fsyncgate\":\"true\",
      \"custom.include_for_node_termination\":\"\",
      \"antithesis.config_image\":\"$ANTITHESIS_DOCKER_REPO/limbo-config:$TAG\",
      \"antithesis.images\":\"$ANTITHESIS_DOCKER_REPO/limbo-workload:$TAG;$ANTITHESIS_DOCKER_REPO/limbo-stress-server:$TAG\"$REPORT_RECIPIENTS
      } }"
