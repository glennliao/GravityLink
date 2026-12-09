package worker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"gravitylink/backend/internal/config"
	"gravitylink/backend/internal/database"
	"gravitylink/backend/internal/model"
	"gravitylink/backend/internal/service"
)

// Run against an isolated PostgreSQL database and Redis instance in integration CI.
func TestPostgresStatisticsFlushAndArchive(t *testing.T) {
	dsn, redisAddr := os.Getenv("GRAVITYLINK_TEST_POSTGRES_DSN"), os.Getenv("GRAVITYLINK_TEST_REDIS_ADDR")
	if dsn == "" || redisAddr == "" {
		t.Skip("set isolated PostgreSQL and Redis test endpoints to run this integration test")
	}
	db, err := database.Connect(config.DriverPostgres, dsn)
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()
	if err := database.EnsureSchema(db); err != nil {
		t.Fatal(err)
	}
	if err := database.EnsureSchema(db); err != nil {
		t.Fatalf("second initialization: %v", err)
	}
	redisClient, err := database.ConnectRedis(redisAddr, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer redisClient.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	tx := db.WithContext(ctx).Begin()
	if tx.Error != nil {
		t.Fatal(tx.Error)
	}
	defer tx.Rollback()

	const linkID uint64 = 7913
	const day = "20251201"
	const today = "20251202"
	body := fmt.Sprintf("%d:%s", linkID, day)
	deviceKey := service.DeviceStatKey(linkID, day)
	geoKey := service.GeoStatKey(linkID, day)
	keys := []string{statPrefixPV + body, statPrefixUV + body, statPrefixHourly + body + ":12", deviceKey, geoKey}
	defer redisClient.Del(context.Background(), keys...)
	flusher := NewStatFlusher(tx, redisClient, logger)
	for _, pv := range []int{3, 5} {
		pipe := redisClient.Pipeline()
		pipe.Set(ctx, keys[0], pv, 0)
		pipe.PFAdd(ctx, keys[1], "10.20.0.1", "10.20.0.2")
		pipe.Set(ctx, keys[2], pv, 0)
		pipe.HSet(ctx, deviceKey, "mobile|iOS|Safari", pv)
		pipe.HSet(ctx, geoKey, "中国"+service.GeoFieldSep+"广东", pv)
		if _, err := pipe.Exec(ctx); err != nil {
			t.Fatal(err)
		}
		for _, flush := range []func(context.Context, string) error{flusher.flushDaily, flusher.flushHourly, flusher.flushDevice, flusher.flushGeo} {
			if err := flush(ctx, today); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, table := range []string{"stat_daily", "stat_hourly", "stat_device", "stat_geo"} {
		var rows []int
		if err := tx.Table(table).Where("link_id = ?", linkID).Pluck("pv", &rows).Error; err != nil {
			t.Fatal(err)
		}
		if len(rows) != 1 || rows[0] != 5 {
			t.Errorf("%s: expected one updated PV row, got %v", table, rows)
		}
	}
	if n, err := redisClient.Exists(ctx, keys...).Result(); err != nil || n != 0 {
		t.Fatalf("successfully flushed keys must be removed, got %d remaining: %v", n, err)
	}

	stamp := time.Date(2025, 12, 1, 12, 0, 0, 0, time.Local)
	sourceApp := "微信"
	access := model.AccessLog{LinkID: linkID, VisitedAt: stamp, IP: "10.20.0.1", Device: "mobile", SourceApp: &sourceApp}
	if err := tx.Create(&access).Error; err != nil {
		t.Fatal(err)
	}
	if err := NewLogArchiver(tx, logger).Archive(ctx, stamp.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var archive model.AccessLog
	if err := tx.Table("access_logs_archive").First(&archive, access.ID).Error; err != nil {
		t.Fatal(err)
	}
	if archive.SourceApp == nil || *archive.SourceApp != sourceApp {
		t.Fatal("archive lost source app")
	}
	var live int64
	if err := tx.Model(&model.AccessLog{}).Where("id = ?", access.ID).Count(&live).Error; err != nil || live != 0 {
		t.Fatalf("archive must move the live record, got %d: %v", live, err)
	}
}
