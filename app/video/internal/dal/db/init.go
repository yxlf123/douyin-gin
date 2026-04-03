package db

import (
	"fmt"

	"douyin-gin/app/video/internal/dal/model"
	"douyin-gin/pkg/database"
)

// Init 执行 Video 服务相关表的自动建表 / 字段增量同步。
// 包含 Tags 字段（json 类型），Agent 打标签功能依赖此列。
func Init() error {
	if err := database.GetDB().AutoMigrate(&model.Video{}); err != nil {
		return fmt.Errorf("video db.Init AutoMigrate failed: %w", err)
	}
	return nil
}
