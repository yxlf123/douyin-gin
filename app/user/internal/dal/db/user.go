package db

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"douyin-gin/app/user/internal/dal/model"
	"douyin-gin/pkg/cache"
	"douyin-gin/pkg/database"
)

// 缓存配置
const userCacheTTL = 5 * time.Minute // 用户信息缓存过期时间

// userCacheKey 生成用户缓存的 Redis Key。
func userCacheKey(userID int64) string {
	return fmt.Sprintf("cache:user:%d", userID)
}

// CreateUser 向数据库写入一条新用户记录。
// user.ID 必须在调用前由 snowflake.NextID() 填充。
func CreateUser(ctx context.Context, user *model.User) error {
	result := database.GetDB().WithContext(ctx).Create(user)
	if result.Error != nil {
		return fmt.Errorf("db.CreateUser: %w", result.Error)
	}
	return nil
}

// GetUserByUsername 根据用户名查询用户，用于登录场景的密码校验。
// 若记录不存在，返回 gorm.ErrRecordNotFound。
// 注：登录场景不走缓存（按 username 查且频率低）。
func GetUserByUsername(ctx context.Context, username string) (*model.User, error) {
	var user model.User
	result := database.GetDB().WithContext(ctx).
		Where("username = ?", username).
		First(&user)
	if result.Error != nil {
		return nil, fmt.Errorf("db.GetUserByUsername(%q): %w", username, result.Error)
	}
	return &user, nil
}

// GetUserByID 根据用户 ID 查询用户详情（Cache-Aside 模式）。
// 优先查 Redis 缓存，未命中时回源 MySQL 并异步写入缓存。
func GetUserByID(ctx context.Context, userID int64) (*model.User, error) {
	key := userCacheKey(userID)

	// ① 查 Redis 缓存
	cached, err := cache.GetRedis().Get(ctx, key).Result()
	if err == nil {
		var user model.User
		if json.Unmarshal([]byte(cached), &user) == nil {
			return &user, nil // 缓存命中
		}
	}

	// ② 缓存未命中，查 MySQL
	var user model.User
	result := database.GetDB().WithContext(ctx).
		Where("id = ?", userID).
		First(&user)
	if result.Error != nil {
		return nil, fmt.Errorf("db.GetUserByID(%d): %w", userID, result.Error)
	}

	// ③ 异步写入缓存（不阻塞主流程）
	go func() {
		data, _ := json.Marshal(user)
		if err := cache.GetRedis().Set(context.Background(), key, data, userCacheTTL).Err(); err != nil {
			log.Printf("[user/cache] 写入缓存失败 key=%s: %v", key, err)
		}
	}()

	return &user, nil
}

// BatchGetUsers 根据 ID 列表批量查询用户（Cache-Aside 模式）。
// 先批量查 Redis，缓存命中的直接返回；未命中的回源 MySQL 后写入缓存。
func BatchGetUsers(ctx context.Context, userIDs []int64) ([]*model.User, error) {
	if len(userIDs) == 0 {
		return nil, nil
	}

	result := make([]*model.User, 0, len(userIDs))
	var missIDs []int64

	// ① 逐个查 Redis（用户数通常 <30，循环开销可接受）
	rdb := cache.GetRedis()
	for _, id := range userIDs {
		cached, err := rdb.Get(ctx, userCacheKey(id)).Result()
		if err == nil {
			var u model.User
			if json.Unmarshal([]byte(cached), &u) == nil {
				result = append(result, &u)
				continue
			}
		}
		missIDs = append(missIDs, id)
	}

	// ② 全部命中，直接返回
	if len(missIDs) == 0 {
		return result, nil
	}

	// ③ 未命中的回源 MySQL
	var dbUsers []*model.User
	dbResult := database.GetDB().WithContext(ctx).
		Where("id IN ?", missIDs).
		Find(&dbUsers)
	if dbResult.Error != nil {
		return nil, fmt.Errorf("db.BatchGetUsers: %w", dbResult.Error)
	}

	// ④ 异步写入缓存
	go func() {
		for _, u := range dbUsers {
			data, _ := json.Marshal(u)
			if err := rdb.Set(context.Background(), userCacheKey(u.ID), data, userCacheTTL).Err(); err != nil {
				log.Printf("[user/cache] 批量写入缓存失败 uid=%d: %v", u.ID, err)
			}
		}
	}()

	result = append(result, dbUsers...)
	return result, nil
}
