#!/bin/sh
# The docker CLI (/usr/local/lib/docker/docker) in a sandbox. The CLI itself talks to registries
# for a build (the token of a pull or push), and only the engine sidecar's relay carries that to
# the gateway: the sidecar writes the settings, for this command and nothing else in the pod.
[ -r /docker/client.env ] && . /docker/client.env
exec /usr/local/lib/docker/docker "$@"
