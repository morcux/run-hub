FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/hub ./cmd/hub && \
    CGO_ENABLED=0 go build -o /out/worker ./cmd/worker

FROM alpine:3.21 AS hub
COPY --from=build /out/hub /usr/local/bin/hub
EXPOSE 50051 8080
ENTRYPOINT ["hub"]

FROM alpine:3.21 AS worker
COPY --from=build /out/worker /usr/local/bin/worker
ENTRYPOINT ["worker"]
