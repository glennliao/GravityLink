package config

import (
	"path/filepath"
	"slices"
	"testing"
)

func TestPostgresConnectionConfiguration(t *testing.T) {
	file := filepath.Join(t.TempDir(), "gravitylink.json")
	t.Setenv("CONFIG_FILE", file)
	t.Setenv("DB_DRIVER", "")
	t.Setenv("POSTGRES_DSN", "")
	const persisted = "postgres://gl:secret@database/gravitylink?sslmode=verify-full"
	if err := SaveFile(file, Config{DatabaseDriver: DriverPostgres, PostgresDSN: persisted}); err != nil {
		t.Fatal(err)
	}
	if cfg := Load(); cfg.Driver() != DriverPostgres || cfg.DatabaseDSN() != persisted {
		t.Fatal("persisted PostgreSQL connection was not restored")
	}
	const override = "postgres://gl:secret@other/gravitylink?sslmode=require"
	t.Setenv("DB_DRIVER", DriverPostgres)
	t.Setenv("POSTGRES_DSN", override)
	if cfg := Load(); cfg.DatabaseDSN() != override {
		t.Fatal("POSTGRES_DSN did not override the stored connection")
	}
	cfg := Config{DatabaseDriver: DriverPostgres, MySQLDSN: "mysql-connection"}
	if !slices.Contains(cfg.MissingRuntimeConfig(), DriverPostgres) {
		t.Fatal("PostgreSQL must not fall back to the MySQL connection")
	}
}
