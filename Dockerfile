# syntax=docker/dockerfile:1
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/keel-kv ./cmd/keel-kv

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/keel-kv /usr/local/bin/keel-kv
USER nonroot:nonroot
EXPOSE 8080 2380
VOLUME ["/data"]
ENTRYPOINT ["/usr/local/bin/keel-kv"]
CMD ["--data-dir=/data"]
