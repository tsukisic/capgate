FROM golang:1.27.5-bookworm AS build
RUN CGO_ENABLED=0 go install -tags='no_clickhouse no_libsql no_mssql no_mysql no_sqlite3 no_vertica no_ydb' github.com/pressly/goose/v3/cmd/goose@v3.26.0
FROM alpine:3.23.4
WORKDIR /app
COPY --from=build /go/bin/goose /usr/local/bin/goose
COPY deploy/migrate.sh ./
COPY migrations/ migrations/
COPY kb/migrations/ kb/migrations/
USER 65532:65532
ENTRYPOINT ["/bin/sh", "migrate.sh"]
