package db

import (
	"fmt"

	"douyin-gin/app/relation/internal/dal/model"
	"douyin-gin/pkg/database"
)

// Init 执行 Relation 服务相关表的自动建表 / 字段增量同步。
func Init() error {
	if err := database.GetDB().AutoMigrate(&model.Follow{}); err != nil {
		return fmt.Errorf("relation db.Init AutoMigrate failed: %w", err)
	}
	return nil
}
