FROM golang:1.27.4-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/
RUN CGO_ENABLED=0 go build -trimpath -o /capgate ./cmd/capgate
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
WORKDIR /app
COPY --from=build /capgate /app/capgate
COPY config.example.yaml /app/config.yaml
COPY providers.example.yaml /app/providers.example.yaml
EXPOSE 8080
ENTRYPOINT ["/app/capgate"]
