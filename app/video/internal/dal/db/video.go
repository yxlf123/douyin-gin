package db

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"douyin-gin/app/video/internal/dal/model"
	"douyin-gin/pkg/cache"
	"douyin-gin/pkg/database"
)

const (
	defaultFeedLimit = 30               // Feed 接口单次最多返回的视频条数
	videoCacheTTL    = 10 * time.Minute // 视频元数据缓存过期时间（视频发布后基本不变）
)

// videoCacheKey 生成视频缓存的 Redis Key。
func videoCacheKey(videoID int64) string {
	return fmt.Sprintf("cache:video:%d", videoID)
}

// CreateVideo 向数据库写入一条视频记录。
// video.ID 必须在调用前由 snowflake.NextID() 填充。
// 写入后不主动写缓存，下次查询时自动回源并缓存。
func CreateVideo(ctx context.Context, video *model.Video) error {
	if err := database.GetDB().WithContext(ctx).Create(video).Error; err != nil {
		return fmt.Errorf("db.CreateVideo: %w", err)
	}
	return nil
}

// GetVideosByLatestTime 获取创建时间早于 latestTime 的最新视频（Feed 翻页）。
// 此查询结果动态性强（每次不同），不适合缓存。
func GetVideosByLatestTime(ctx context.Context, latestTime time.Time, limit int) ([]*model.Video, error) {
	if limit <= 0 {
		limit = defaultFeedLimit
	}

	var videos []*model.Video
	err := database.GetDB().WithContext(ctx).
		Where("created_at < ?", latestTime).
		Order("created_at DESC").
		Limit(limit).
		Find(&videos).Error
	if err != nil {
		return nil, fmt.Errorf("db.GetVideosByLatestTime: %w", err)
	}
	return videos, nil
}

// GetVideosByAuthorID 根据作者 ID 获取其全部发布视频（按创建时间倒序）。
// 列表查询不缓存（新发布视频需要立即可见）。
func GetVideosByAuthorID(ctx context.Context, authorID int64) ([]*model.Video, error) {
	var videos []*model.Video
	err := database.GetDB().WithContext(ctx).
		Where("author_id = ?", authorID).
		Order("created_at DESC").
		Find(&videos).Error
	if err != nil {
		return nil, fmt.Errorf("db.GetVideosByAuthorID(%d): %w", authorID, err)
	}
	return videos, nil
}

// BatchGetVideosByIDs 根据 ID 列表批量查询视频（Cache-Aside 模式）。
// 先查 Redis 缓存，未命中的回源 MySQL 后异步写入缓存。
func BatchGetVideosByIDs(ctx context.Context, videoIDs []int64) ([]*model.Video, error) {
	if len(videoIDs) == 0 {
		return nil, nil
	}

	result := make([]*model.Video, 0, len(videoIDs))
	var missIDs []int64

	// ① 逐个查 Redis
	rdb := cache.GetRedis()
	for _, id := range videoIDs {
		cached, err := rdb.Get(ctx, videoCacheKey(id)).Result()
		if err == nil {
			var v model.Video
			if json.Unmarshal([]byte(cached), &v) == nil {
				result = append(result, &v)
				continue
			}
		}
		missIDs = append(missIDs, id)
	}

	// ② 全部命中
	if len(missIDs) == 0 {
		return result, nil
	}

	// ③ 未命中的回源 MySQL
	var dbVideos []*model.Video
	err := database.GetDB().WithContext(ctx).
		Where("id IN ?", missIDs).
		Find(&dbVideos).Error
	if err != nil {
		return nil, fmt.Errorf("db.BatchGetVideosByIDs: %w", err)
	}

	// ④ 异步写入缓存
	go func() {
		for _, v := range dbVideos {
			data, _ := json.Marshal(v)
			if err := rdb.Set(context.Background(), videoCacheKey(v.ID), data, videoCacheTTL).Err(); err != nil {
				log.Printf("[video/cache] 批量写入缓存失败 vid=%d: %v", v.ID, err)
			}
		}
	}()

	result = append(result, dbVideos...)
	return result, nil
}
