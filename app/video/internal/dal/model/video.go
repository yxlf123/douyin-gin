package model

import "gorm.io/gorm"

// Video 视频数据库模型。
// 继承 gorm.Model 获得 CreatedAt / UpdatedAt / DeletedAt（软删除）。
// ID 使用雪花算法手动生成，不依赖数据库自增。
// 互动数据（点赞数 / 评论数）不在此表存物理字段，
// 由 Interaction 服务通过 MQ 异步维护，查询时由 Gateway 聚合。
type Video struct {
	gorm.Model
	ID       int64  `gorm:"primaryKey;autoIncrement:false;comment:雪花算法视频ID"`
	AuthorID int64  `gorm:"not null;index;comment:作者用户ID"`
	PlayURL  string `gorm:"not null;size:512;comment:视频播放URL（MinIO/CDN）"`
	CoverURL string `gorm:"size:512;comment:视频封面URL"`
	Title    string `gorm:"not null;size:128;comment:视频标题"`
	Tags     string `gorm:"type:json;default:null;comment:视频标签(AI生成 JSON数组，如[\"萌宠\",\"日常\",\"搞笑\"])"`
}

// TableName 指定 GORM 映射的表名。
func (Video) TableName() string {
	return "videos"
}
