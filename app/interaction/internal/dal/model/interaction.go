package model

import "gorm.io/gorm"

// Favorite 点赞记录表。
// 使用软删除（IsDeleted）代替物理删除，保留操作历史，方便后续审计和计数。
// 联合唯一索引 (user_id, video_id) 保证每个用户对同一视频只有一条记录。
type Favorite struct {
	gorm.Model
	ID        int64 `gorm:"primaryKey;autoIncrement:false;comment:雪花算法ID"`
	UserID    int64 `gorm:"not null;uniqueIndex:idx_user_video;comment:用户ID"`
	VideoID   int64 `gorm:"not null;uniqueIndex:idx_user_video;comment:视频ID"`
	IsDeleted bool  `gorm:"not null;default:false;comment:是否已取消点赞（软删除标记）"`
}

func (Favorite) TableName() string { return "favorites" }

// Comment 评论记录表。
// 使用 gorm.Model 的 DeletedAt 实现评论的软删除（用于删评论接口）。
type Comment struct {
	gorm.Model
	ID      int64  `gorm:"primaryKey;autoIncrement:false;comment:雪花算法评论ID"`
	UserID  int64  `gorm:"not null;index;comment:评论者用户ID"`
	VideoID int64  `gorm:"not null;index;comment:所属视频ID"`
	Content string `gorm:"not null;size:512;comment:评论内容"`
}

func (Comment) TableName() string { return "comments" }
