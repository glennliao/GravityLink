package database

import (
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"
)

func openPostgres(dsn string) (gorm.Dialector, error) {
	if !strings.HasPrefix(dsn, "postgres://") && !strings.HasPrefix(dsn, "postgresql://") {
		return nil, errors.New("PostgreSQL connection string must be a postgres:// URL")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL connection URL")
	}
	// Match the application time zone for calendar-day and hour aggregates.
	if zone := time.Now().Location().String(); zone != "Local" {
		config.RuntimeParams["timezone"] = zone
	}
	return postgresDialect{Dialector: postgres.Dialector{Config: &postgres.Config{Conn: stdlib.OpenDB(*config)}}}, nil
}

// Shared models retain their MySQL enum tags. PostgreSQL stores their string values.
type postgresDialect struct{ postgres.Dialector }

func (d postgresDialect) DataTypeOf(field *schema.Field) string {
	if strings.HasPrefix(string(field.DataType), "enum(") {
		return "varchar(32)"
	}
	return d.Dialector.DataTypeOf(field)
}

func (d postgresDialect) Migrator(db *gorm.DB) gorm.Migrator {
	m := d.Dialector.Migrator(db).(postgres.Migrator)
	m.Migrator.Config.Dialector = d
	return m
}

func ensurePostgresIndexesAndArchive(db *gorm.DB) error {
	for _, sql := range []string{
		"CREATE UNIQUE INDEX IF NOT EXISTS uk_links_code_lower ON links (lower(code))",
		"CREATE UNIQUE INDEX IF NOT EXISTS uk_link_code_aliases_old_code_lower ON link_code_aliases (lower(old_code))",
		"CREATE TABLE IF NOT EXISTS access_logs_archive (LIKE access_logs INCLUDING CONSTRAINTS INCLUDING INDEXES)",
	} {
		if err := db.Exec(sql).Error; err != nil {
			return err
		}
	}
	return nil
}
