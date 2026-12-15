FROM golang:1.27.5-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/benchstub/ cmd/benchstub/
COPY internal/healthprobe/ internal/healthprobe/
RUN CGO_ENABLED=0 go build -trimpath -o /benchstub ./cmd/benchstub

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
WORKDIR /app
COPY --from=build /benchstub /app/benchstub
EXPOSE 19090
ENTRYPOINT ["/app/benchstub"]
