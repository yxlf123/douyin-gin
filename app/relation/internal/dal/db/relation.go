package db

import (
	"context"
	"fmt"

	"douyin-gin/app/relation/internal/dal/model"
	"douyin-gin/pkg/database"

	"gorm.io/gorm/clause"
)

// UpsertFollow 关注或取消关注（Upsert 语义）。
// 利用 ON CONFLICT 解决高并发重复点击导致的重复写入问题。
// action=1 关注(IsDeleted=false)，action=2 取关(IsDeleted=true)。
func UpsertFollow(ctx context.Context, follow *model.Follow) error {
	err := database.GetDB().WithContext(ctx).
		Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "user_id"}, {Name: "to_user_id"}},
			DoUpdates: clause.AssignmentColumns([]string{"is_deleted", "updated_at"}),
		}).
		Create(follow).Error
	if err != nil {
		return fmt.Errorf("db.UpsertFollow: %w", err)
	}
	return nil
}

// GetFollowingUserIDs 获取 userID 关注的人的 ID 列表（我的关注列表）。
func GetFollowingUserIDs(ctx context.Context, userID int64) ([]int64, error) {
	var ids []int64
	err := database.GetDB().WithContext(ctx).
		Model(&model.Follow{}).
		Select("to_user_id").
		Where("user_id = ? AND is_deleted = false", userID).
		Scan(&ids).Error
	if err != nil {
		return nil, fmt.Errorf("db.GetFollowingUserIDs(%d): %w", userID, err)
	}
	return ids, nil
}

// GetFollowerUserIDs 获取 userID 的粉丝 ID 列表（关注我的人）。
func GetFollowerUserIDs(ctx context.Context, userID int64) ([]int64, error) {
	var ids []int64
	err := database.GetDB().WithContext(ctx).
		Model(&model.Follow{}).
		Select("user_id").
		Where("to_user_id = ? AND is_deleted = false", userID).
		Scan(&ids).Error
	if err != nil {
		return nil, fmt.Errorf("db.GetFollowerUserIDs(%d): %w", userID, err)
	}
	return ids, nil
}

// IsFollowing 判断 actorID 是否关注了 targetID。
func IsFollowing(ctx context.Context, actorID, targetID int64) (bool, error) {
	var count int64
	err := database.GetDB().WithContext(ctx).
		Model(&model.Follow{}).
		Where("user_id = ? AND to_user_id = ? AND is_deleted = false", actorID, targetID).
		Count(&count).Error
	if err != nil {
		return false, fmt.Errorf("db.IsFollowing(%d→%d): %w", actorID, targetID, err)
	}
	return count > 0, nil
}
