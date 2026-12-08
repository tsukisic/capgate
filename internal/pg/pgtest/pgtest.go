// Package pgtest starts PostgreSQL and applies the repository migrations.
package pgtest

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/tsukisic/capgate/internal/pg"
	"gorm.io/gorm"
)

func Open(t *testing.T) *gorm.DB {
	t.Helper()
	db, provider := Start(t)
	if _, err := provider.Up(t.Context()); err != nil {
		t.Fatal(err)
	}
	return db
}

// Start opens a fresh database with a migration provider for staged upgrades.
func Start(t *testing.T) (*gorm.DB, *goose.Provider) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping PostgreSQL container integration test in -short mode")
	}
	ctx := context.Background()
	container, err := postgres.Run(ctx, "paradedb/paradedb:v0.26.0-pg17", postgres.WithDatabase("capgate"), postgres.WithUsername("capgate"), postgres.WithPassword("capgate"), postgres.BasicWaitStrategies())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(ctx); err != nil {
			t.Error(err)
		}
	})
	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	db, err := pg.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	_, file, _, _ := runtime.Caller(0)
	provider, err := goose.NewProvider(goose.DialectPostgres, pool, os.DirFS(filepath.Join(filepath.Dir(file), "../../../migrations")), goose.WithTableName("public.goose_version_capgate"))
	if err != nil {
		t.Fatal(err)
	}
	return db, provider
}
