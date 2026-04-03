package mq

import (
	"encoding/json"
	"fmt"
	"log"

	"douyin-gin/pkg/rabbitmq"

	amqp "github.com/rabbitmq/amqp091-go"
)

// MQ 路由常量（点赞走 Fanout Exchange，评论走默认 Direct Exchange）。
const (
	// FavoriteExchange 点赞消息的 Fanout 交换机名。
	// 所有绑定到此 Exchange 的队列都会收到一份消息副本（广播语义）。
	FavoriteExchange = "douyin.favorite.exchange"

	// FavoriteQueueInteraction Interaction 服务专属点赞队列（负责 MySQL 落库）。
	FavoriteQueueInteraction = "interaction.favorite.queue"

	CommentQueue = "douyin.comment.queue"
)

// ─────────────────────────────────────────────────────────────────
//  消息体定义
// ─────────────────────────────────────────────────────────────────

// FavoriteMessage 点赞 / 取消点赞的 MQ 消息体。
type FavoriteMessage struct {
	FavoriteID int64 `json:"favorite_id"` // 雪花算法预先生成（Upsert 时用 ON CONFLICT）
	UserID     int64 `json:"user_id"`
	VideoID    int64 `json:"video_id"`
	ActionType int32 `json:"action_type"` // 1-点赞  2-取消点赞
}

// CommentMessage 发布 / 删除评论的 MQ 消息体。
type CommentMessage struct {
	CommentID   int64  `json:"comment_id"` // 雪花算法生成（发布时有效）
	UserID      int64  `json:"user_id"`
	VideoID     int64  `json:"video_id"`
	ActionType  int32  `json:"action_type"`  // 1-发布  2-删除
	CommentText string `json:"comment_text"` // 发布时必填
}

// ─────────────────────────────────────────────────────────────────
//  生产者：publish helpers
// ─────────────────────────────────────────────────────────────────

// PublishFavoriteAction 将点赞操作广播到 Fanout Exchange。
// 所有绑定到 douyin.favorite.exchange 的队列（Interaction 落库、Agent 画像）
// 都会各自收到一份完整的消息副本，彻底解决竞争消费丢数据问题。
func PublishFavoriteAction(msg *FavoriteMessage) error {
	return publishToExchange(FavoriteExchange, msg)
}

// PublishCommentAction 将评论操作推入 MQ。
func PublishCommentAction(msg *CommentMessage) error {
	return publish(CommentQueue, msg)
}

// publishToExchange 将消息发布到指定 Fanout Exchange（routing key 留空，由 Exchange 广播）。
func publishToExchange(exchangeName string, body any) error {
	ch, err := rabbitmq.GetChannel()
	if err != nil {
		return fmt.Errorf("mq.publishToExchange: get channel failed: %w", err)
	}
	defer ch.Close()

	// 声明 Fanout 交换机（幂等）
	if err = ch.ExchangeDeclare(
		exchangeName, // name
		"fanout",     // type：广播给所有绑定的队列
		true,         // durable
		false,        // auto-delete
		false,        // internal
		false,        // no-wait
		nil,          // args
	); err != nil {
		return fmt.Errorf("mq.publishToExchange: exchange declare failed: %w", err)
	}

	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("mq.publishToExchange: marshal failed: %w", err)
	}

	err = ch.Publish(
		exchangeName, // 指定交换机
		"",           // routing key 留空（fanout 忽略 routing key）
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         data,
		},
	)
	if err != nil {
		return fmt.Errorf("mq.publishToExchange(%s): %w", exchangeName, err)
	}

	log.Printf("[mq] 消息已广播到 Exchange %s", exchangeName)
	return nil
}

// publish 序列化消息体并推送到指定队列（点对点直发模式，用于评论等不需要广播的业务）。
func publish(queueName string, body any) error {
	ch, err := rabbitmq.GetChannel()
	if err != nil {
		return fmt.Errorf("mq.publish: get channel failed: %w", err)
	}
	defer ch.Close()

	// 声明队列（幂等，已存在则直接使用）
	if _, err = ch.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
		return fmt.Errorf("mq.publish: queue declare failed: %w", err)
	}

	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("mq.publish: marshal failed: %w", err)
	}

	err = ch.Publish(
		"",        // default exchange (默认交换机)
		queueName, // routing key = 队列名 (直接精准投递到队列)
		false,     // mandatory
		false,     // immediate
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent, // 消息持久化
			Body:         data,
		},
	)
	if err != nil {
		return fmt.Errorf("mq.publish(%s): %w", queueName, err)
	}

	log.Printf("[mq] 消息已点对点发布到队列 %s", queueName)
	return nil
}
