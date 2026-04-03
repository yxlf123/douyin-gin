package db

import (
	"fmt"

	"douyin-gin/app/interaction/internal/dal/model"
	"douyin-gin/pkg/database"
)

// Init 执行 Interaction 服务相关表的自动建表 / 字段增量同步。
// 同时迁移 Favorite 和 Comment 两张表。
func Init() error {
	if err := database.GetDB().AutoMigrate(
		&model.Favorite{},
		&model.Comment{},
	); err != nil {
		return fmt.Errorf("interaction db.Init AutoMigrate failed: %w", err)
	}
	return nil
}
