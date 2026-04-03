// Package service 混合推荐引擎。
//
// 推荐策略（召回 → 过滤 → 排序）：
//
//	召回层（Recall）：
//	  - 从 Redis ZSET user_profile:{uid} 取 Top10 兴趣标签
//	  - 强兴趣（Rank 1-3）  配额 60%
//	  - 弱兴趣（Rank 4-10） 配额 20%
//	  - 最新视频（兜底）    配额 20%
//	  冷启动：画像为空时 100% 返回最新视频
//
//	过滤层（Filter）：
//	  - Redis Set user_seen:{uid} 记录已曝光视频 ID
//	  - SISMEMBER 去重已看过的视频
//
//	排序层（Sort）：
//	  - rand.Shuffle 内存乱序，增加视频流的新鲜感
//	  - 将本次推荐的 video_id 加入 user_seen（7 天 TTL）
package service

import (
	"context"
	"fmt"
	"github.com/redis/go-redis/v9"
	"log"
	"math/rand"
	"time"

	"douyin-gin/pkg/cache"
	"douyin-gin/pkg/database"
)

const (
	feedSize    = 30                 // 每次推荐返回的视频数量
	seenKeyTTL  = 7 * 24 * time.Hour // user_seen SET 的过期时间
	strongTopN  = 3                  // 强兴趣标签数
	profileTopN = 10                 // 画像取 Top 标签数
)

// ─────────────────────────────────────────────────────────────────
//  入口：BuildRecommendFeed
// ─────────────────────────────────────────────────────────────────

// BuildRecommendFeed 是推荐引擎的核心入口，对外屏蔽所有算法细节。
// 返回 ~30 个去重、乱序的 video_id 列表。
func BuildRecommendFeed(ctx context.Context, userID int64) ([]int64, error) {
	// 冷启动：游客或画像为空时直接返回最新视频
	if userID <= 0 {
		return fetchLatestVideoIDs(ctx, feedSize)
	}

	tags, err := fetchUserProfile(ctx, userID)
	if err != nil || len(tags) == 0 {
		log.Printf("[recommend] uid=%d 画像为空，走冷启动最新流", userID)
		return fetchLatestVideoIDs(ctx, feedSize)
	}

	// 按兴趣强弱划分标签
	strongTags := tags[:minInt(strongTopN, len(tags))]
	weakTags := tags[minInt(strongTopN, len(tags)):]

	// 各召回层配额
	strongQuota := int(float64(feedSize) * 0.60)
	weakQuota := int(float64(feedSize) * 0.20)
	freshQuota := feedSize - strongQuota - weakQuota

	// 并发召回（简化为串行，实际可用 errgroup 并发）
	var candidates []int64
	strong, _ := fetchVideoIDsByTags(ctx, strongTags, strongQuota)
	candidates = append(candidates, strong...)

	weak, _ := fetchVideoIDsByTags(ctx, weakTags, weakQuota)
	candidates = append(candidates, weak...)

	fresh, _ := fetchLatestVideoIDs(ctx, freshQuota)
	candidates = append(candidates, fresh...)

	// 过滤已看过的视频
	filtered := filterSeen(ctx, userID, deduplicate(candidates))

	// 内存乱序
	rand.Shuffle(len(filtered), func(i, j int) {
		filtered[i], filtered[j] = filtered[j], filtered[i]
	})

	// 截取 feedSize 上限
	if len(filtered) > feedSize {
		filtered = filtered[:feedSize]
	}

	// 记录本次曝光到 user_seen（异步，不影响返回速度）
	go markSeen(context.Background(), userID, filtered)

	log.Printf("[recommend] uid=%d 推荐完成：strong=%d weak=%d fresh=%d filtered=%d",
		userID, len(strong), len(weak), len(fresh), len(filtered))

	return filtered, nil
}

// ─────────────────────────────────────────────────────────────────
//  Redis 用户画像操作
// ─────────────────────────────────────────────────────────────────

// fetchUserProfile 从 Redis ZSET 获取用户兴趣标签（按 score 降序 = 强兴趣在前）。
func fetchUserProfile(ctx context.Context, userID int64) ([]string, error) {
	key := profileKey(userID)
	// ZREVRANGE ... WITHSCORES：取 Top profileTopN（score 高 = 强兴趣）
	result, err := cache.GetRedis().ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:   key,
		Start: 0,
		Stop:  int64(profileTopN - 1),
		Rev:   true,
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("fetchUserProfile: %w", err)
	}
	return result, nil
}

// profileKey 同 consumer.go 中的 profileKey，统一命名规范。
func profileKey(userID int64) string {
	return fmt.Sprintf("user_profile:%d", userID)
}

// seenKey 已看过视频的 Redis Set Key。
func seenKey(userID int64) string {
	return fmt.Sprintf("user_seen:%d", userID)
}

// ─────────────────────────────────────────────────────────────────
//  MySQL 视频 ID 召回
// ─────────────────────────────────────────────────────────────────

// fetchVideoIDsByTags 根据标签从 MySQL 召回视频 ID。
// videos.tags 存储的是 JSON 数组字符串（如 `["萌宠","日常","搞笑"]`），
// 使用 JSON_OVERLAPS (MySQL 8.0+) 或 LIKE 模糊匹配（兼容老版本）。
func fetchVideoIDsByTags(ctx context.Context, tags []string, limit int) ([]int64, error) {
	if len(tags) == 0 || limit <= 0 {
		return nil, nil
	}

	// 将标签拼为 JSON 数组，利用 MySQL JSON_OVERLAPS 查找包含任一标签的视频
	// 兼容写法：多个 LIKE 条件 OR 组合
	db := database.GetDB().WithContext(ctx)
	query := db.Model(nil).Select("id").Table("videos").
		Where("deleted_at IS NULL").
		Order("created_at DESC").
		Limit(limit)

	// 构造 OR LIKE 条件兼容 MySQL 5.7
	for i, tag := range tags {
		condition := fmt.Sprintf("tags LIKE '%%%s%%'", tag)
		if i == 0 {
			query = query.Where(condition)
		} else {
			query = query.Or(condition)
		}
	}

	var ids []int64
	if err := query.Scan(&ids).Error; err != nil {
		return nil, fmt.Errorf("fetchVideoIDsByTags: %w", err)
	}
	return ids, nil
}

// fetchLatestVideoIDs 兜底召回：按最新发布时间返回视频 ID。
func fetchLatestVideoIDs(ctx context.Context, limit int) ([]int64, error) {
	var ids []int64
	err := database.GetDB().WithContext(ctx).
		Table("videos").
		Select("id").
		Where("deleted_at IS NULL").
		Order("created_at DESC").
		Limit(limit).
		Scan(&ids).Error
	if err != nil {
		return nil, fmt.Errorf("fetchLatestVideoIDs: %w", err)
	}
	return ids, nil
}

// ─────────────────────────────────────────────────────────────────
//  过滤 & 去重
// ─────────────────────────────────────────────────────────────────

// filterSeen 使用 Redis Set 过滤已曝光的视频。
// 批量使用 SISMEMBER 循环判断（视频数量小时效率可接受；大规模可改用 Lua Script 或 SMEMBERS 一次取出）。
func filterSeen(ctx context.Context, userID int64, ids []int64) []int64 {
	if len(ids) == 0 {
		return ids
	}
	key := seenKey(userID)
	rdb := cache.GetRedis()

	result := make([]int64, 0, len(ids))
	for _, id := range ids {
		seen, err := rdb.SIsMember(ctx, key, id).Result()
		if err != nil {
			log.Printf("[recommend] filterSeen error: %v", err)
			result = append(result, id) // 查询失败时保守放行
			continue
		}
		if !seen {
			result = append(result, id)
		}
	}
	return result
}

// markSeen 将本次推荐的 video_id 加入 user_seen Set 并设置 7 天过期。
// 在后台 goroutine 中异步执行，不影响接口响应时间。
func markSeen(ctx context.Context, userID int64, ids []int64) {
	if len(ids) == 0 {
		return
	}
	key := seenKey(userID)
	rdb := cache.GetRedis()

	members := make([]any, len(ids))
	for i, id := range ids {
		members[i] = id
	}

	pipe := rdb.Pipeline()
	pipe.SAdd(ctx, key, members...)
	pipe.Expire(ctx, key, seenKeyTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		log.Printf("[recommend] markSeen pipeline error: uid=%d err=%v", userID, err)
	}
}

// ─────────────────────────────────────────────────────────────────
//  工具函数
// ─────────────────────────────────────────────────────────────────

// deduplicate 对 []int64 去重，保持首次出现顺序。
func deduplicate(ids []int64) []int64 {
	seen := make(map[int64]struct{}, len(ids))
	result := make([]int64, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			result = append(result, id)
		}
	}
	return result
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
