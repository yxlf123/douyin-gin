package db

import (
	"context"
	"fmt"
	"time"

	"douyin-gin/app/interaction/internal/dal/model"
	"douyin-gin/pkg/database"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ─────────────────────────────────────────────────────────────────
//  Favorite CRUD
// ─────────────────────────────────────────────────────────────────

// UpsertFavorite 点赞或取消点赞（Upsert 语义）。
// 若记录不存在则创建；若存在则更新 IsDeleted 标记。
// action=1 点赞（IsDeleted=false），action=2 取消（IsDeleted=true）。
func UpsertFavorite(ctx context.Context, fav *model.Favorite) error {
	err := database.GetDB().WithContext(ctx).
		Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "user_id"}, {Name: "video_id"}},
			DoUpdates: clause.AssignmentColumns([]string{"is_deleted", "updated_at"}),
		}).
		Create(fav).Error
	if err != nil {
		return fmt.Errorf("db.UpsertFavorite: %w", err)
	}
	return nil
}

// GetFavoriteVideoIDsByUserID 获取用户点赞过的视频 ID 列表（未删除的记录）。
func GetFavoriteVideoIDsByUserID(ctx context.Context, userID int64) ([]int64, error) {
	var videoIDs []int64
	err := database.GetDB().WithContext(ctx).
		Model(&model.Favorite{}).
		Select("video_id").
		Where("user_id = ? AND is_deleted = false", userID).
		Scan(&videoIDs).Error
	if err != nil {
		return nil, fmt.Errorf("db.GetFavoriteVideoIDsByUserID(%d): %w", userID, err)
	}
	return videoIDs, nil
}

// GetVideoFavoriteCounts 批量查询视频的点赞数及当前用户是否已点赞。
// favInfos：key=videoID, value={count, isLiked}
func GetVideoFavoriteCounts(ctx context.Context, videoIDs []int64, actorID int64) (map[int64]*FavoriteInfo, error) {
	if len(videoIDs) == 0 {
		return nil, nil
	}

	// 1. 批量查各视频的点赞总数
	type countRow struct {
		VideoID int64
		Count   int64
	}
	var counts []countRow
	err := database.GetDB().WithContext(ctx).
		Model(&model.Favorite{}).
		Select("video_id, COUNT(*) as count").
		Where("video_id IN ? AND is_deleted = false", videoIDs).
		Group("video_id").
		Scan(&counts).Error
	if err != nil {
		return nil, fmt.Errorf("db.GetVideoFavoriteCounts count: %w", err)
	}

	result := make(map[int64]*FavoriteInfo, len(videoIDs))

	// 第一步：提前占位！遍历前端传来的所有 videoIDs，给每个视频都初始化为 0 赞
	for _, vid := range videoIDs {
		result[vid] = &FavoriteInfo{
			FavoriteCount: 0,
			IsFavorite:    false,
		}
	}

	// 第二步：拿着 MySQL 真正查到的有赞的数据，去覆盖刚才的 0
	for _, row := range counts {
		if info, ok := result[row.VideoID]; ok {
			info.FavoriteCount = row.Count // 把 0 替换成真实的赞数
		}
	}

	// 2. 查 actorID 对这批视频的点赞状态
	if actorID > 0 {
		var likedVideoIDs []int64
		err = database.GetDB().WithContext(ctx).
			Model(&model.Favorite{}).
			Select("video_id").
			Where("user_id = ? AND video_id IN ? AND is_deleted = false", actorID, videoIDs).
			Scan(&likedVideoIDs).Error
		if err != nil {
			return nil, fmt.Errorf("db.GetVideoFavoriteCounts liked: %w", err)
		}
		for _, vid := range likedVideoIDs {
			if info, ok := result[vid]; ok {
				info.IsFavorite = true
			}
		}
	}

	return result, nil
}

// FavoriteInfo 点赞聚合信息，供 GetVideoFavoriteCount RPC 使用。
type FavoriteInfo struct {
	FavoriteCount int64
	IsFavorite    bool
}

// ─────────────────────────────────────────────────────────────────
//  Comment CRUD
// ─────────────────────────────────────────────────────────────────

// CreateComment 写入评论记录。
func CreateComment(ctx context.Context, c *model.Comment) error {
	if err := database.GetDB().WithContext(ctx).Create(c).Error; err != nil {
		return fmt.Errorf("db.CreateComment: %w", err)
	}
	return nil
}

// DeleteComment 软删除评论（只允许删除自己的评论）。
func DeleteComment(ctx context.Context, commentID, userID int64) error {
	result := database.GetDB().WithContext(ctx).
		Where("id = ? AND user_id = ?", commentID, userID).
		Delete(&model.Comment{})
	if result.Error != nil {
		return fmt.Errorf("db.DeleteComment: %w", result.Error)
	}
	if result.RowsAffected == 0 {
		return gorm.ErrRecordNotFound
	}
	return nil
}

// GetCommentsByVideoID 获取视频的评论列表（按创建时间倒序）。
func GetCommentsByVideoID(ctx context.Context, videoID int64) ([]*model.Comment, error) {
	var comments []*model.Comment
	err := database.GetDB().WithContext(ctx).
		Where("video_id = ?", videoID).
		Order("created_at DESC").
		Find(&comments).Error
	if err != nil {
		return nil, fmt.Errorf("db.GetCommentsByVideoID(%d): %w", videoID, err)
	}
	return comments, nil
}

// GetCommentByID 根据 ID 查询评论（用于发布后返回完整评论对象）。
func GetCommentByID(ctx context.Context, commentID int64) (*model.Comment, error) {
	var c model.Comment
	err := database.GetDB().WithContext(ctx).
		Where("id = ?", commentID).
		First(&c).Error
	if err != nil {
		return nil, fmt.Errorf("db.GetCommentByID(%d): %w", commentID, err)
	}
	return &c, nil
}

// commentToCreateDate 将 CreatedAt 格式化为抖音风格 MM-DD。
func CommentToCreateDate(t time.Time) string {
	return t.Format("01-02")
}
