#!/bin/sh

set -e

export DOCKER_REPO_URL=$ANTITHESIS_DOCKER_REPO

export IMAGE_NAME=limbo-stress-server

# A workflow run gives its commit as the tag. Then two experiments that run at
# the same time do not mix the images of two commits.
export DOCKER_IMAGE_VERSION=${ANTITHESIS_IMAGE_TAG:-antithesis-latest}

# The stress server is a stage of the Dockerfile of the workload. The two
# images have the same binary, and the second build reuses the first one.
export DOCKER_BUILD_ARGS="--build-arg antithesis=true --target server"

export DOCKERFILE=Dockerfile.antithesis

export DOCKER_DIR=.

docker login -u _json_key https://$ANTITHESIS_DOCKER_HOST --password "$ANTITHESIS_REGISTRY_KEY"

"$(dirname "$0")/publish-docker.sh"
