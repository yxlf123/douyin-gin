// Package mq Video 服务的 MQ 生产者。
// 视频发布成功落库后，异步推送消息到 RabbitMQ，
// 供下游 Agent 服务消费并调用大模型生成 AI 标签。
package mq

import (
	"encoding/json"
	"fmt"
	"log"

	"douyin-gin/pkg/rabbitmq"

	amqp "github.com/rabbitmq/amqp091-go"
)

// VideoPublishQueue 新视频发布的通知队列（Agent 消费端与此常量保持一致）。
const VideoPublishQueue = "douyin.video.publish.queue"

// VideoPublishMessage 新视频发布的 MQ 消息体。
// 字段与 Agent 服务的 VideoPublishMessage 完全一致，确保 JSON 反序列化不出错。
type VideoPublishMessage struct {
	VideoID  int64  `json:"video_id"`
	AuthorID int64  `json:"author_id"`
	Title    string `json:"title"`
	CoverURL string `json:"cover_url"`
}

// PublishVideoPublish 在视频元数据落库成功后调用此函数，将消息推入 MQ。
// 调用方（Service Handler）无需等待 Agent 打标签完成，接口延迟不受影响。
func PublishVideoPublish(msg *VideoPublishMessage) error {
	ch, err := rabbitmq.GetChannel()
	if err != nil {
		return fmt.Errorf("video/mq: get channel failed: %w", err)
	}
	defer ch.Close()

	// 声明队列（幂等，已存在则直接使用；Agent 启动时也会声明同名队列）
	if _, err = ch.QueueDeclare(VideoPublishQueue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("video/mq: queue declare failed: %w", err)
	}

	data, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("video/mq: marshal failed: %w", err)
	}

	err = ch.Publish(
		"",               // 默认 Exchange（direct 模式，routing key = 队列名）
		VideoPublishQueue, // routing key
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent, // 持久化，MQ 重启后不丢消息
			Body:         data,
		},
	)
	if err != nil {
		return fmt.Errorf("video/mq: publish failed: %w", err)
	}

	log.Printf("[video/mq] 新视频发布消息已入队，vid=%d title=%s", msg.VideoID, msg.Title)
	return nil
}
