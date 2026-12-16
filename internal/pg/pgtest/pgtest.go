// Package pgtest starts PostgreSQL and applies the repository migrations.
package pgtest

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/tsukisic/capgate/internal/pg"
	"gorm.io/gorm"
)

const (
	paradeDBImage = "paradedb/paradedb:v0.26.0-pg17"
	envTestPGDSN  = "CAPGATE_TEST_PG_DSN"
)

var (
	sharedOnce sync.Once
	sharedInst *sharedPostgres
	sharedErr  error

	dbSeq atomic.Uint64
)

type sharedPostgres struct {
	adminDSN string
	adminDB  *sql.DB

	tplOnce sync.Once
	tplName string
	tplErr  error
	tplMu   sync.Mutex
}

// Open returns an isolated, fully migrated PostgreSQL database backed by a
// shared ParadeDB instance and a once-migrated template database.
func Open(t *testing.T) *gorm.DB {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping PostgreSQL container integration test in -short mode")
	}
	inst := getSharedPostgres(t)
	tplName, err := inst.ensureTemplate()
	if err != nil {
		t.Fatalf("prepare pgtest template database: %v", err)
	}

	dbName := nextDBName("capgate_t")
	if err := inst.createFromTemplate(dbName, tplName); err != nil {
		t.Fatalf("create test database from template: %v", err)
	}
	registerDropCleanup(t, inst, dbName)

	return openIsolatedDB(t, inst, dbName)
}

// Start opens a fresh empty database with a migration provider for staged upgrades.
func Start(t *testing.T) (*gorm.DB, *goose.Provider) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping PostgreSQL container integration test in -short mode")
	}
	inst := getSharedPostgres(t)
	dbName := nextDBName("capgate_m")
	if err := inst.createEmpty(dbName); err != nil {
		t.Fatalf("create empty test database: %v", err)
	}
	registerDropCleanup(t, inst, dbName)

	db := openIsolatedDB(t, inst, dbName)
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	provider, err := newMigrationProvider(pool)
	if err != nil {
		t.Fatal(err)
	}
	return db, provider
}

func getSharedPostgres(t *testing.T) *sharedPostgres {
	t.Helper()
	sharedOnce.Do(func() {
		baseDSN := strings.TrimSpace(os.Getenv(envTestPGDSN))
		if baseDSN == "" {
			ctx := context.Background()
			container, err := postgres.Run(
				ctx,
				paradeDBImage,
				postgres.WithDatabase("capgate"),
				postgres.WithUsername("capgate"),
				postgres.WithPassword("capgate"),
				postgres.BasicWaitStrategies(),
			)
			if err != nil {
				sharedErr = fmt.Errorf("start ParadeDB container: %w", err)
				return
			}
			// Ryuk automatically terminates this shared per-package container when the test binary exits.
			baseDSN, err = container.ConnectionString(ctx, "sslmode=disable")
			if err != nil {
				sharedErr = fmt.Errorf("read ParadeDB connection string: %w", err)
				return
			}
		}

		adminDSN, err := withDBName(baseDSN, "postgres")
		if err != nil {
			sharedErr = err
			return
		}
		adminGorm, err := pg.OpenWithPool(adminDSN, pg.PoolConfig{
			MaxOpenConns: 4,
			MaxIdleConns: 1,
		})
		if err != nil {
			sharedErr = fmt.Errorf("open admin connection: %w", err)
			return
		}
		adminDB, err := adminGorm.DB()
		if err != nil {
			sharedErr = fmt.Errorf("unwrap admin sql.DB: %w", err)
			return
		}
		sharedInst = &sharedPostgres{
			adminDSN: adminDSN,
			adminDB:  adminDB,
		}
	})
	if sharedErr != nil {
		t.Fatal(sharedErr)
	}
	return sharedInst
}

func (s *sharedPostgres) ensureTemplate() (string, error) {
	s.tplOnce.Do(func() {
		name := fmt.Sprintf("capgate_tpl_%d", os.Getpid())
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()

		if _, err := s.adminDB.ExecContext(ctx, fmt.Sprintf(`DROP DATABASE IF EXISTS %q WITH (FORCE)`, name)); err != nil {
			s.tplErr = fmt.Errorf("drop stale template %s: %w", name, err)
			return
		}
		if _, err := s.adminDB.ExecContext(ctx, fmt.Sprintf(`CREATE DATABASE %q`, name)); err != nil {
			s.tplErr = fmt.Errorf("create template %s: %w", name, err)
			return
		}

		tplDSN, err := withDBName(s.adminDSN, name)
		if err != nil {
			s.tplErr = err
			return
		}
		tplGorm, err := pg.OpenWithPool(tplDSN, pg.PoolConfig{
			MaxOpenConns: 2,
			MaxIdleConns: 0,
		})
		if err != nil {
			s.tplErr = fmt.Errorf("open template %s: %w", name, err)
			return
		}
		pool, err := tplGorm.DB()
		if err != nil {
			s.tplErr = fmt.Errorf("unwrap template pool %s: %w", name, err)
			return
		}
		provider, err := newMigrationProvider(pool)
		if err != nil {
			_ = pool.Close()
			s.tplErr = fmt.Errorf("init template migration provider: %w", err)
			return
		}
		if _, err := provider.Up(ctx); err != nil {
			_ = pool.Close()
			s.tplErr = fmt.Errorf("migrate template %s: %w", name, err)
			return
		}
		if err := pool.Close(); err != nil {
			s.tplErr = fmt.Errorf("close template pool %s: %w", name, err)
			return
		}
		_, _ = s.adminDB.ExecContext(
			ctx,
			`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()`,
			name,
		)
		s.tplName = name
	})
	return s.tplName, s.tplErr
}

func (s *sharedPostgres) createEmpty(dbName string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := s.adminDB.ExecContext(ctx, fmt.Sprintf(`CREATE DATABASE %q`, dbName))
	return err
}

func (s *sharedPostgres) createFromTemplate(dbName, tplName string) error {
	s.tplMu.Lock()
	defer s.tplMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stmt := fmt.Sprintf(`CREATE DATABASE %q TEMPLATE %q`, dbName, tplName)
	var lastErr error
	for range 8 {
		if _, err := s.adminDB.ExecContext(ctx, stmt); err != nil {
			lastErr = err
			if strings.Contains(err.Error(), "55006") || strings.Contains(err.Error(), "being accessed by other users") {
				_, _ = s.adminDB.ExecContext(
					ctx,
					`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()`,
					tplName,
				)
				time.Sleep(50 * time.Millisecond)
				continue
			}
			return err
		}
		return nil
	}
	return lastErr
}

func (s *sharedPostgres) dropDB(dbName string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, err := s.adminDB.ExecContext(ctx, fmt.Sprintf(`DROP DATABASE IF EXISTS %q WITH (FORCE)`, dbName))
	return err
}

func registerDropCleanup(t *testing.T, inst *sharedPostgres, dbName string) {
	t.Helper()
	// Registered before pool.Close() cleanup so LIFO closes the pool first, then drops the DB.
	t.Cleanup(func() {
		if err := inst.dropDB(dbName); err != nil {
			t.Logf("drop test database %s: %v", dbName, err)
		}
	})
}

func openIsolatedDB(t *testing.T, inst *sharedPostgres, dbName string) *gorm.DB {
	t.Helper()
	dsn, err := withDBName(inst.adminDSN, dbName)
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
	return db
}

func newMigrationProvider(pool *sql.DB) (*goose.Provider, error) {
	_, file, _, _ := runtime.Caller(0)
	return goose.NewProvider(
		goose.DialectPostgres,
		pool,
		os.DirFS(filepath.Join(filepath.Dir(file), "../../../migrations")),
		goose.WithTableName("public.goose_version_capgate"),
	)
}

func nextDBName(prefix string) string {
	return fmt.Sprintf("%s_%d_%d", prefix, os.Getpid(), dbSeq.Add(1))
}

func withDBName(dsn, dbName string) (string, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return "", fmt.Errorf("parse postgres DSN: %w", err)
	}
	u.Path = "/" + dbName
	return u.String(), nil
}
