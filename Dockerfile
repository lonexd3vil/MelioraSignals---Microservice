# ---- build -----------------------------------------------------------------
# The Worker is deployed separately (`make worker-deploy`); this image is only
# the ingest service.
FROM golang:1.27.2-bookworm AS build

WORKDIR /src
COPY go.mod ./
COPY . .

ARG VERSION=dev
ENV CGO_ENABLED=0 GOOS=linux
RUN go build -trimpath -ldflags "-s -w -X main.Version=${VERSION}" \
    -o /out/signals .

# ---- runtime ---------------------------------------------------------------
FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/signals /usr/local/bin/signals

ENV HOST=0.0.0.0 \
    PORT=8080 \
    ENV=production \
    SIGNALS_SINK=worker

EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/signals"]
