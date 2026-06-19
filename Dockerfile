FROM golang:1.22-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY internal ./internal
COPY pkg ./pkg
COPY cmd ./cmd

ARG CMD=broker
RUN CGO_ENABLED=0 go build -o /app/service ./cmd/${CMD}

FROM alpine:3.20
WORKDIR /app
COPY --from=builder /app/service /app/service
ENTRYPOINT ["/app/service"]
