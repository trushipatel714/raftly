FROM golang:1.24-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /out/raftly ./cmd/raftly

FROM alpine:3.20
COPY --from=build /out/raftly /usr/local/bin/raftly
ENTRYPOINT ["raftly"]
