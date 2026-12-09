package database

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"gravitylink/backend/internal/config"
	"gravitylink/backend/internal/model"
)

func Connect(driver, dsn string) (*gorm.DB, error) {
	if dsn == "" {
		return nil, fmt.Errorf("missing %s connection string", driver)
	}
	var dialector gorm.Dialector
	switch driver {
	case config.DriverMySQL:
		dialector = mysql.Open(dsn)
	case config.DriverPostgres:
		var err error
		dialector, err = openPostgres(dsn)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unsupported database driver %q", driver)
	}
	db, err := gorm.Open(dialector, &gorm.Config{
		TranslateError:       driver == config.DriverPostgres,
		DisableAutomaticPing: true,
		Logger: logger.New(log.New(os.Stdout, "", log.LstdFlags), logger.Config{
			SlowThreshold:             time.Second,
			LogLevel:                  logger.Warn,
			IgnoreRecordNotFoundError: true,
			ParameterizedQueries:      true,
		}),
	})
	if err != nil {
		if sqlDB, handleErr := db.DB(); handleErr == nil {
			_ = sqlDB.Close()
		}
		return nil, err
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxIdleConns(10)
	sqlDB.SetMaxOpenConns(50)
	sqlDB.SetConnMaxLifetime(time.Hour)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}

	return db, nil
}

func EnsureSchema(db *gorm.DB) error {
	if db.Dialector.Name() == config.DriverPostgres {
		return db.Transaction(func(tx *gorm.DB) error {
			if err := tx.Exec("SELECT pg_advisory_xact_lock(?)", int64(570081223)).Error; err != nil {
				return err
			}
			return ensureSchema(tx)
		})
	}
	return ensureSchema(db)
}

func ensureSchema(db *gorm.DB) error {
	isPostgres := db.Dialector.Name() == config.DriverPostgres
	models := []any{
		&model.Material{}, &model.ShareCard{}, &model.WechatAccount{},
		&model.User{},
		&model.AuthSession{},
		&model.InstallationState{},
		&model.AuditLog{},
		&model.SystemConfig{},
		// P2 新表：始终 AutoMigrate（API 密钥 + 卡密系统）
		&model.ApiKey{},
		&model.KamiProject{},
		&model.KamiItem{},
		&model.KamiIssuance{},
		// 旧码别名：换码后旧码自动跳转
		&model.LinkCodeAlias{},
	}
	if isPostgres || !db.Migrator().HasTable(&model.Link{}) {
		models = append(models,
			&model.Domain{},
			&model.Link{},
			&model.ChannelConfig{},
			&model.RoutingStrategy{},
			&model.RoutingTarget{},
			&model.LandingPage{},
			&model.AccessLog{},
			&model.StatDaily{},
			&model.StatHourly{},
			&model.StatGeo{},
			&model.StatDevice{},
		)
	}
	if !isPostgres {
		for _, idx := range []struct {
			value            any
			oldName, newName string
		}{
			{&model.ApiKey{}, "uk_token_hash", "uk_api_key_token_hash"},
			{&model.RoutingStrategy{}, "uk_link_id", "uk_routing_strategy_link_id"},
		} {
			m := db.Migrator()
			if m.HasTable(idx.value) && m.HasIndex(idx.value, idx.oldName) && !m.HasIndex(idx.value, idx.newName) {
				if err := m.RenameIndex(idx.value, idx.oldName, idx.newName); err != nil {
					return err
				}
			}
		}
	}
	if err := db.AutoMigrate(models...); err != nil {
		return err
	}
	for _, name := range []string{"ExpireAt", "Owner", "WxRemark"} {
		if !db.Migrator().HasColumn(&model.RoutingTarget{}, name) {
			if err := db.Migrator().AddColumn(&model.RoutingTarget{}, name); err != nil {
				return err
			}
		}
	}
	// P1 已有表新列：Link（UA 访问限制+客服在线时段+旧版ID）、AccessLog（来源 APP）
	for _, col := range []struct {
		Model interface{}
		Name  string
	}{
		{&model.Link{}, "AccessRule"},
		{&model.Link{}, "OnlineSchedule"},
		{&model.Link{}, "LegacyID"},
		{&model.AccessLog{}, "SourceApp"},
		{&model.ShareCard{}, "LegacyID"},
	} {
		if !db.Migrator().HasColumn(col.Model, col.Name) {
			if err := db.Migrator().AddColumn(col.Model, col.Name); err != nil {
				return err
			}
		}
	}
	if isPostgres {
		if err := ensurePostgresIndexesAndArchive(db); err != nil {
			return err
		}
	} else {
		// LandingPage.Template enum 扩展（kf/kami 新模板类型，已有库需 ALTER 扩展）
		db.Exec("ALTER TABLE landing_pages MODIFY COLUMN template ENUM('liveqr','redirect_notice','custom','kf','kami') NOT NULL DEFAULT 'liveqr'")

		if err := db.Exec("CREATE TABLE IF NOT EXISTS access_logs_archive LIKE access_logs").Error; err != nil {
			return err
		}
	}
	if err := MigrateVersions(db); err != nil {
		return err
	}
	return VerifySchema(db)
}

// VerifySchema 校验已存在表的关键列定义与 GORM 模型一致。
// AutoMigrate 不会修改已有列的约束，历史库可能残留旧结构（例如 users.email NOT NULL），
// 这里显式报错并给出修复提示，避免运行期才暴露。
func VerifySchema(db *gorm.DB) error {
	// 仅校验模型中定义为可空的列；NOT NULL 列由 AutoMigrate 正常处理
	nullableColumns := []struct {
		model  any
		table  string
		column string
	}{
		{&model.User{}, "users", "email"},
	}
	for _, check := range nullableColumns {
		columnTypes, err := db.Migrator().ColumnTypes(check.model)
		if err != nil {
			return fmt.Errorf("inspect column %s.%s: %w", check.table, check.column, err)
		}
		for _, ct := range columnTypes {
			if ct.Name() != check.column {
				continue
			}
			nullable, _ := ct.Nullable()
			if !nullable {
				return fmt.Errorf(
					"数据库表结构与当前版本不一致：列 %s.%s 应允许为空，请修复后重试",
					check.table, check.column,
				)
			}
		}
	}
	return nil
}

func ConnectRedis(addr string, password string, db int) (*redis.Client, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       db,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		return nil, err
	}

	return client, nil
}
