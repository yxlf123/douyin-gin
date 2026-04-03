package model

import "gorm.io/gorm"

// Follow 关注关系表。
// 联合唯一索引 (user_id, to_user_id) 保证关注关系的唯一性。
// IsDeleted 实现软删除：取消关注时不删除记录，仅标记 IsDeleted=true，
// 方便后续统计操作次数、审计追踪。
type Follow struct {
	gorm.Model
	ID       int64 `gorm:"primaryKey;autoIncrement:false;comment:雪花算法ID"`
	UserID   int64 `gorm:"not null;uniqueIndex:idx_user_to_user;index;comment:关注者用户ID"`
	ToUserID int64 `gorm:"not null;uniqueIndex:idx_user_to_user;comment:被关注者用户ID"`
	IsDeleted bool  `gorm:"not null;default:false;comment:是否已取消关注（软删除标记）"`
}

func (Follow) TableName() string { return "follows" }
