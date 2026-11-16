FROM golang:1.27.1-bookworm AS build
RUN CGO_ENABLED=0 go install -tags='no_clickhouse no_libsql no_mssql no_mysql no_sqlite3 no_vertica no_ydb' github.com/pressly/goose/v3/cmd/goose@v3.26.0
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /go/bin/goose /goose
COPY migrations/ /migrations/
ENTRYPOINT ["/goose", "-dir", "/migrations", "-table", "public.goose_version_gw", "postgres"]
CMD ["up"]
