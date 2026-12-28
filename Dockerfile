# syntax=docker/dockerfile:1
FROM golang:1.23 AS build
ARG VERSION=dev
WORKDIR /src
COPY go.mod ./
COPY . .
ENV CGO_ENABLED=0
RUN go build -trimpath \
      -ldflags "-s -w -X github.com/VegetableDev0701/hello-go/internal/daemon.Version=${VERSION} -X github.com/VegetableDev0701/hello-go/internal/cli.Version=${VERSION}" \
      -o /out/ ./cmd/kvd ./cmd/kvctl ./cmd/kvbench
# An empty data directory to copy into the final image with the right owner.
RUN mkdir /empty-data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
# The image has no shell, so the data directory is created here, owned by the
# non-root user. Volumes mounted on it inherit that ownership.
COPY --from=build --chown=65532:65532 /empty-data /data
# Client API and peer traffic.
EXPOSE 8000 7000
VOLUME /data
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/kvd"]
CMD ["-data-dir", "/data", "-listen-client", "0.0.0.0:8000", "-listen-raft", "0.0.0.0:7000"]
