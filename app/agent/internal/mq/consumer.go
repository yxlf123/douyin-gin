// Package mq Agent 服务的 MQ 消费者。
// 负责两条消费链路：
//  1. consumeVideoPublish：监听新视频发布 → LLM 打标签 → 更新 MySQL tags 字段
//  2. consumeInteractionForProfile：监听点赞事件 → 查视频标签 → ZINCRBY 更新 Redis 用户画像
package mq

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"time"

	"douyin-gin/app/agent/internal/llm"
	"douyin-gin/pkg/cache"
	"douyin-gin/pkg/database"
	"douyin-gin/pkg/rabbitmq"
)

// Queue / Exchange 名称常量
const (
	VideoPublishQueue = "douyin.video.publish.queue" // 新视频发布通知（由 Video 服务推入）

	// FavoriteExchange 点赞消息的 Fanout 交换机名（与 Interaction 服务保持一致）。
	FavoriteExchange = "douyin.favorite.exchange"

	// AgentFavoriteQueue Agent 服务专属点赞队列（负责 Redis 画像更新）。
	// Fanout Exchange 广播后，每个绑定队列都会收到完整消息副本，不再与 Interaction 竞争。
	AgentFavoriteQueue = "agent.favorite.queue"
)

// VideoPublishMessage 新视频发布的 MQ 消息体（由 Video 服务推入）。
type VideoPublishMessage struct {
	VideoID  int64  `json:"video_id"`
	AuthorID int64  `json:"author_id"`
	Title    string `json:"title"`
	CoverURL string `json:"cover_url"`
}

// FavoriteMessage 点赞 / 取消点赞的 MQ 消息体。
// 在此处自行定义，避免跨 internal 包导入（Go 访问规则禁止）。
type FavoriteMessage struct {
	FavoriteID int64 `json:"favorite_id"`
	UserID     int64 `json:"user_id"`
	VideoID    int64 `json:"video_id"`
	ActionType int32 `json:"action_type"` // 1-点赞  2-取消点赞
}

// ─────────────────────────────────────────────────────────────────
//  StartConsume 启动 Agent 所有消费者
// ─────────────────────────────────────────────────────────────────

// StartConsume 启动 Agent 服务的两条消费链路（后台 goroutine）。
func StartConsume() {
	go consumeVideoPublish()
	go consumeInteractionForProfile()
	log.Println("[agent/mq] 消费者已启动：video_publish & interaction(favorite) 队列")
}

// ─────────────────────────────────────────────────────────────────
//  链路 1：新视频发布 → LLM 打标签 → 存库
// ─────────────────────────────────────────────────────────────────

func consumeVideoPublish() {
	ch, err := rabbitmq.GetChannel()
	if err != nil {
		log.Fatalf("[agent/mq] video publish consumer: get channel failed: %v", err)
	}

	if _, err = ch.QueueDeclare(VideoPublishQueue, true, false, false, false, nil); err != nil {
		log.Fatalf("[agent/mq] video publish consumer: queue declare failed: %v", err)
	}
	_ = ch.Qos(1, 0, false)

	msgs, err := ch.Consume(VideoPublishQueue, "agent-video-tag", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("[agent/mq] video publish consumer: consume failed: %v", err)
	}

	log.Printf("[agent/mq] 开始监听队列 %s", VideoPublishQueue)
	for d := range msgs {
		handleVideoPublish(d.Body)
		_ = d.Ack(false)
	}
}

func handleVideoPublish(body []byte) {
	var msg VideoPublishMessage
	if err := json.Unmarshal(body, &msg); err != nil {
		log.Printf("[agent/mq] video publish: unmarshal failed: %v，消息丢弃", err)
		return
	}

	// LLM 打标签：超时不阻塞消费链路，失败打日志跳过
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tagsJSON, err := llm.GenerateTags(ctx, msg.Title, msg.CoverURL)
	if err != nil {
		log.Printf("[agent/mq] video publish: LLM 打标签失败，vid=%d err=%v", msg.VideoID, err)
		return
	}

	result := database.GetDB().WithContext(ctx).
		Exec("UPDATE videos SET tags = ? WHERE id = ?", tagsJSON, msg.VideoID)
	if result.Error != nil {
		log.Printf("[agent/mq] video publish: 写入 tags 失败，vid=%d err=%v", msg.VideoID, result.Error)
		return
	}

	log.Printf("[agent/mq] video publish: 打标签成功，vid=%d tags=%s", msg.VideoID, tagsJSON)
}

// ─────────────────────────────────────────────────────────────────
//  链路 2：点赞事件 → 查视频标签 → ZINCRBY 更新用户画像
// ─────────────────────────────────────────────────────────────────

func consumeInteractionForProfile() {
	ch, err := rabbitmq.GetChannel()
	if err != nil {
		log.Fatalf("[agent/mq] interaction consumer: get channel failed: %v", err)
	}

	// ① 声明 Fanout 交换机（与 Interaction 服务生产者保持一致，幂等）
	if err = ch.ExchangeDeclare(
		FavoriteExchange,
		"fanout",
		true,  // durable
		false, // auto-delete
		false, // internal
		false, // no-wait
		nil,
	); err != nil {
		log.Fatalf("[agent/mq] interaction consumer: exchange declare failed: %v", err)
	}

	// ② 声明 Agent 专属队列（独立于 Interaction 的队列，两边各自持有完整消息副本）
	if _, err = ch.QueueDeclare(AgentFavoriteQueue, true, false, false, false, nil); err != nil {
		log.Fatalf("[agent/mq] interaction consumer: queue declare failed: %v", err)
	}

	// ③ 绑定专属队列到 Fanout Exchange
	//    fanout 类型忽略 routing key，凡绑定到此 Exchange 的队列均可收到广播消息
	if err = ch.QueueBind(AgentFavoriteQueue, "", FavoriteExchange, false, nil); err != nil {
		log.Fatalf("[agent/mq] interaction consumer: queue bind failed: %v", err)
	}

	_ = ch.Qos(1, 0, false)

	msgs, err := ch.Consume(AgentFavoriteQueue, "agent-profile", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("[agent/mq] interaction consumer: consume failed: %v", err)
	}

	log.Printf("[agent/mq] 开始监听专属队列 %s（Fanout Exchange: %s）画像更新", AgentFavoriteQueue, FavoriteExchange)
	for d := range msgs {
		handleFavoriteForProfile(d.Body)
		_ = d.Ack(false)
	}
}

func handleFavoriteForProfile(body []byte) {
	var msg FavoriteMessage
	if err := json.Unmarshal(body, &msg); err != nil {
		log.Printf("[agent/mq] profile: unmarshal failed: %v", err)
		return
	}

	ctx := context.Background()

	// 1. 查询视频的 tags 字段
	var tagsJSON string
	row := database.GetDB().WithContext(ctx).
		Raw("SELECT tags FROM videos WHERE id = ?", msg.VideoID).
		Row()
	if err := row.Scan(&tagsJSON); err != nil || tagsJSON == "" {
		log.Printf("[agent/mq] profile: 视频 tags 为空，vid=%d，跳过画像更新", msg.VideoID)
		return
	}

	var tags []string
	if err := json.Unmarshal([]byte(tagsJSON), &tags); err != nil || len(tags) == 0 {
		log.Printf("[agent/mq] profile: tags 解析失败，vid=%d tagsJSON=%s", msg.VideoID, tagsJSON)
		return
	}

	// 2. 点赞 +1；取消点赞 -1
	delta := 1.0
	if msg.ActionType == 2 {
		delta = -1.0
	}

	// 3. Redis ZSET：user_profile:{user_id} → tag:score
	profileKey := fmt.Sprintf("user_profile:%s", strconv.FormatInt(msg.UserID, 10))
	rdb := cache.GetRedis()
	for _, tag := range tags {
		if err := rdb.ZIncrBy(ctx, profileKey, delta, tag).Err(); err != nil {
			log.Printf("[agent/mq] profile: ZINCRBY 失败，uid=%d tag=%s err=%v", msg.UserID, tag, err)
		}
	}

	log.Printf("[agent/mq] profile: 画像更新完成，uid=%d action=%d tags=%v delta=%.0f",
		msg.UserID, msg.ActionType, tags, delta)
}
