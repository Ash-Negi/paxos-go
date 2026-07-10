# Build stage: static binary, no CGO.
FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -o /paxos-server ./cmd/paxos-server

# Runtime stage: distroless, nothing but the binary.
FROM gcr.io/distroless/static-debian12
COPY --from=build /paxos-server /paxos-server
EXPOSE 8080 9100
ENTRYPOINT ["/paxos-server"]
