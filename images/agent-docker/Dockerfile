# syntax=docker/dockerfile:1
# The container engine sidecar of an agent pod (cmd/agent-docker): podman's own image, pinned by
# digest, with BuildKit's rootless binaries. Runs as uid 1000 in a pod with hostUsers: false.
ARG PODMAN_IMAGE
ARG BUILDKIT_IMAGE
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/agent-docker ./cmd/agent-docker

FROM ${BUILDKIT_IMAGE} AS buildkit

FROM alpine:3.22 AS buildx
ARG TARGETARCH
ARG BUILDX_VERSION
ADD --chmod=0755 https://github.com/docker/buildx/releases/download/${BUILDX_VERSION}/buildx-${BUILDX_VERSION}.linux-${TARGETARCH} /docker-buildx

FROM ${PODMAN_IMAGE}
ARG PODMAN_IMAGE
ARG BUILDKIT_IMAGE
LABEL io.agent-sandbox.podman.image="${PODMAN_IMAGE}" io.agent-sandbox.buildkit.image="${BUILDKIT_IMAGE}"
# The base's settings put every container in the pod's namespaces and force fuse-overlayfs; the
# engine's own settings replace them. uid 1000 is the base's `podman`, with its subordinate ids
# inside the pod's 65536.
RUN rm -rf /etc/containers/containers.conf /etc/containers/*.conf.d/20-image_build.conf /home/podman/.config \
 && test "$(id -u podman)" = 1000 && grep -q '^podman:' /etc/subuid && command -v pasta crun newuidmap /usr/libexec/podman/catatonit >/dev/null
# A drop-in, and a late one: the base's vendor drop-in names its own runtime and is read after
# /etc/containers/containers.conf.
COPY images/agent-docker/containers.conf /etc/containers/containers.conf.d/90-agent-sandbox.conf
COPY images/agent-docker/storage.conf /etc/containers/
COPY images/agent-docker/buildkitd.toml /etc/buildkit/buildkitd.toml
COPY --from=buildkit /usr/bin/buildkitd /usr/bin/buildkit-runc /usr/local/bin/
COPY --from=buildx /docker-buildx /usr/local/bin/docker-buildx
COPY --from=build /out/agent-docker /usr/local/bin/agent-docker
RUN ln -s agent-docker /usr/local/bin/agent-crun && ln -s agent-docker /usr/local/bin/agent-buildkit-runc \
 # a compose file that mounts /var/run/docker.sock names a path the engine must have
 && ln -s /docker/docker.sock /run/docker.sock
ENV HOME=/var/lib/agent-docker-private/home XDG_RUNTIME_DIR=/var/lib/agent-docker-private/xdg TMPDIR=/var/lib/agent-docker/tmp
USER 1000:1000
WORKDIR /
# Containers' monitors and what podman leaves behind end up with PID 1, which has to reap them;
# in agent-docker itself that would take the exit statuses of its own children away.
ENTRYPOINT ["/usr/libexec/podman/catatonit", "--", "/usr/local/bin/agent-docker"]
