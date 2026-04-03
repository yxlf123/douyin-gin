package mq

import (
	"context"
	"encoding/json"
	"log"

	"douyin-gin/app/interaction/internal/dal/db"
	"douyin-gin/app/interaction/internal/dal/model"
	"douyin-gin/pkg/rabbitmq"
	"douyin-gin/pkg/snowflake"
)

// StartConsume 启动所有队列的后台消费者 Goroutine。
// 必须在 main.go 中、gRPC Server 启动前调用。
func StartConsume() {
	go consumeFavorite()
	go consumeComment()
	log.Println("[mq] 消费者已启动：favorite & comment 队列")
}

// ─────────────────────────────────────────────────────────────────
//  Favorite 消费者
// ─────────────────────────────────────────────────────────────────

func consumeFavorite() {
	ch, err := rabbitmq.GetChannel()
	if err != nil {
		log.Fatalf("[mq] favorite consumer: get channel failed: %v", err)
	}
	// 消费者 Channel 长期持有，不 defer Close

	// ① 声明 Fanout 交换机（与生产者声明一致，幂等）
	if err = ch.ExchangeDeclare(
		FavoriteExchange, // 与 producer.go 常量一致
		"fanout",
		true,  // durable
		false, // auto-delete
		false, // internal
		false, // no-wait
		nil,
	); err != nil {
		log.Fatalf("[mq] favorite consumer: exchange declare failed: %v", err)
	}

	// ② 声明 Interaction 专属队列（durable，避免服务重启后丢失积压消息）
	if _, err = ch.QueueDeclare(FavoriteQueueInteraction, true, false, false, false, nil); err != nil {
		log.Fatalf("[mq] favorite consumer: queue declare failed: %v", err)
	}

	// ③ 将专属队列绑定到 Fanout Exchange（routing key 留空，fanout 忽略）
	//    效果：Exchange 收到消息后，广播一份副本到此队列
	if err = ch.QueueBind(FavoriteQueueInteraction, "", FavoriteExchange, false, nil); err != nil {
		log.Fatalf("[mq] favorite consumer: queue bind failed: %v", err)
	}

	// prefetch=1：每次只取一条，处理完 Ack 后再取下一条
	_ = ch.Qos(1, 0, false)

	msgs, err := ch.Consume(FavoriteQueueInteraction, "interaction-favorite", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("[mq] favorite consumer: consume failed: %v", err)
	}

	log.Printf("[mq] 开始监听专属队列 %s（Fanout Exchange: %s）", FavoriteQueueInteraction, FavoriteExchange)
	for d := range msgs {
		handleFavorite(d.Body)
		_ = d.Ack(false)
	}
}


func handleFavorite(body []byte) {
	var msg FavoriteMessage
	if err := json.Unmarshal(body, &msg); err != nil {
		log.Printf("[mq] favorite: unmarshal failed: %v，消息已丢弃", err)
		return
	}

	isDeleted := msg.ActionType == 2 // 2-取消点赞

	fav := &model.Favorite{
		ID:        msg.FavoriteID,
		UserID:    msg.UserID,
		VideoID:   msg.VideoID,
		IsDeleted: isDeleted,
	}

	if err := db.UpsertFavorite(context.Background(), fav); err != nil {
		log.Printf("[mq] favorite: upsert failed: %v，uid=%d vid=%d", err, msg.UserID, msg.VideoID)
		// 注意：此处仍然 Ack，避免 poison message 无限重投。
		// 生产环境应将失败消息转入死信队列 (DLQ) 再告警。
		return
	}

	log.Printf("[mq] favorite: 落库成功，uid=%d vid=%d action=%d", msg.UserID, msg.VideoID, msg.ActionType)
}

// ─────────────────────────────────────────────────────────────────
//  Comment 消费者
// ─────────────────────────────────────────────────────────────────

func consumeComment() {
	ch, err := rabbitmq.GetChannel()
	if err != nil {
		log.Fatalf("[mq] comment consumer: get channel failed: %v", err)
	}

	if _, err = ch.QueueDeclare(CommentQueue, true, false, false, false, nil); err != nil {
		log.Fatalf("[mq] comment consumer: queue declare failed: %v", err)
	}

	_ = ch.Qos(1, 0, false)

	msgs, err := ch.Consume(CommentQueue, "", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("[mq] comment consumer: consume failed: %v", err)
	}

	log.Printf("[mq] 开始监听队列 %s", CommentQueue)
	for d := range msgs {
		handleComment(d.Body)
		_ = d.Ack(false)
	}
}

func handleComment(body []byte) {
	var msg CommentMessage
	if err := json.Unmarshal(body, &msg); err != nil {
		log.Printf("[mq] comment: unmarshal failed: %v，消息已丢弃", err)
		return
	}

	ctx := context.Background()

	switch msg.ActionType {
	case 1: // 发布评论
		// CommentID 由生产者（gRPC Handler）在发送消息前预先生成
		commentID := msg.CommentID
		if commentID <= 0 {
			commentID = snowflake.NextID() // 兜底：消费者侧生成
		}
		c := &model.Comment{
			ID:      commentID,
			UserID:  msg.UserID,
			VideoID: msg.VideoID,
			Content: msg.CommentText,
		}
		if err := db.CreateComment(ctx, c); err != nil {
			log.Printf("[mq] comment: create failed: %v", err)
			return
		}
		log.Printf("[mq] comment: 评论落库成功，cid=%d uid=%d vid=%d", commentID, msg.UserID, msg.VideoID)

	case 2: // 删除评论
		if err := db.DeleteComment(ctx, msg.CommentID, msg.UserID); err != nil {
			log.Printf("[mq] comment: delete failed: %v，cid=%d", err, msg.CommentID)
			return
		}
		log.Printf("[mq] comment: 评论删除成功，cid=%d uid=%d", msg.CommentID, msg.UserID)

	default:
		log.Printf("[mq] comment: 未知 action_type=%d，消息已丢弃", msg.ActionType)
	}
}
