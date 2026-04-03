package model

import "gorm.io/gorm"

// User 用户数据库模型。
// 继承 gorm.Model 获得 CreatedAt / UpdatedAt / DeletedAt 三个标准字段（软删除）。
// ID 使用雪花算法手动生成，故不使用 autoIncrement。
type User struct {
	gorm.Model
	ID              int64  `gorm:"primaryKey;autoIncrement:false;comment:雪花算法用户ID"`
	Username        string `gorm:"uniqueIndex;not null;size:64;comment:用户名（唯一）"`
	Password        string `gorm:"not null;size:128;comment:bcrypt哈希密码"`
	Avatar          string `gorm:"size:512;comment:头像URL"`
	BackgroundImage string `gorm:"size:512;comment:个人页背景图URL"`
	Signature       string `gorm:"size:256;comment:个人简介"`
}

// TableName 指定 GORM 映射的表名。
func (User) TableName() string {
	return "users"
}
