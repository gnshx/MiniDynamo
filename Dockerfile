FROM golang:1.22-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -o /out/minidynamo ./cmd/minidynamo && go build -o /out/dynamocli ./cmd/dynamocli

FROM alpine:3.20
WORKDIR /app
COPY --from=builder /out/minidynamo /out/dynamocli /usr/local/bin/
EXPOSE 7001 8081
ENTRYPOINT ["minidynamo"]
