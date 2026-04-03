package db

import (
	"fmt"

	"douyin-gin/app/user/internal/dal/model"
	"douyin-gin/pkg/database"
)

// Init 执行 User 服务相关表的自动建表 / 字段增量同步。
// 调用时机：database.InitDB() 成功之后，业务逻辑启动之前。
// AutoMigrate 只做增量（新增列 / 新增索引），不会删除或缩短已有列，生产安全。
func Init() error {
	if err := database.GetDB().AutoMigrate(&model.User{}); err != nil {
		return fmt.Errorf("user db.Init AutoMigrate failed: %w", err)
	}
	return nil
}
