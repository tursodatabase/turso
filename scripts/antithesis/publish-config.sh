#!/bin/sh

set -e

export DOCKER_REPO_URL=$ANTITHESIS_DOCKER_REPO

export IMAGE_NAME=limbo-config

export DOCKER_IMAGE_VERSION=${ANTITHESIS_IMAGE_TAG:-antithesis-latest}

export DOCKER_BUILD_ARGS="--build-arg antithesis=true"

export DOCKERFILE=testing/stress/Dockerfile.antithesis-config

# The compose file names the workload image and the server image. Give them
# the tag of this build, so that the config image starts the images of its
# own commit.
DOCKER_DIR=$(mktemp -d)
trap 'rm -rf "$DOCKER_DIR"' EXIT
sed "s/:antithesis-latest\$/:$DOCKER_IMAGE_VERSION/" testing/stress/docker-compose.yaml > "$DOCKER_DIR/docker-compose.yaml"
if [ -f testing/stress/git.diff ]; then
    cp testing/stress/git.diff "$DOCKER_DIR/"
fi
export DOCKER_DIR

docker login -u _json_key https://$ANTITHESIS_DOCKER_HOST --password "$ANTITHESIS_REGISTRY_KEY"

${BASH_SOURCE%/*}/publish-docker.sh
