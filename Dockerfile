FROM --platform=$BUILDPLATFORM golang:1.24.10-alpine@sha256:12c199a889439928e36df7b4c5031c18bfdad0d33cdeae5dd35b2de369b5fbf5 AS build
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o /adapter ./cmd/adapter

FROM scratch
COPY --from=build /adapter /adapter
USER 65532:65532
EXPOSE 23790
ENTRYPOINT ["/adapter", "--listen", "0.0.0.0:23790", "--backend", "http://store.internal"]
