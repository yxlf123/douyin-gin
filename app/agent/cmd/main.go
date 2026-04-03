package main

import (
	"context"
	"fmt"
	"log"
	"net"

	"douyin-gin/app/agent/internal/mq"
	"douyin-gin/app/agent/internal/service"
	agent "douyin-gin/idl/pb/agent"
	"douyin-gin/pkg/cache"
	"douyin-gin/pkg/config"
	"douyin-gin/pkg/database"
	"douyin-gin/pkg/discovery"
	"douyin-gin/pkg/graceful"
	pkgpprof "douyin-gin/pkg/pprof"
	"douyin-gin/pkg/rabbitmq"

	"google.golang.org/grpc"
)

func main() {
	// ── 1. 加载配置 ───────────────────────────────────────────────────────────
	// 尝试加载当前目录下的 config (Docker 环境)
	err := config.Init("./config")
	if err != nil {
		// 如果找不到，尝试加载本地开发环境的路径
		err = config.Init("../../../config")
		if err != nil {
			log.Fatalf("配置加载失败: %v", err)
		}
	}
	log.Println("[agent] 配置加载成功")

	// ── 2. 初始化基础设施 ─────────────────────────────────────────────────────
	if err := database.InitDB(); err != nil {
		log.Fatalf("[agent] MySQL 初始化失败: %v", err)
	}
	log.Println("[agent] MySQL 连接成功（读 videos.tags 字段）")

	if err := cache.InitRedis(); err != nil {
		log.Fatalf("[agent] Redis 初始化失败: %v", err)
	}
	log.Println("[agent] Redis 连接成功（用户画像 ZSET + user_seen Set）")

	if err := discovery.InitEtcd(); err != nil {
		log.Fatalf("[agent] Etcd 初始化失败: %v", err)
	}
	log.Println("[agent] Etcd 连接成功")

	if err := rabbitmq.InitRabbitMQ(); err != nil {
		log.Fatalf("[agent] RabbitMQ 初始化失败: %v", err)
	}
	log.Println("[agent] RabbitMQ 连接成功")

	// ── 3. 启动 MQ 消费者（打标签 & 画像更新）───────────────────────────────
	// 必须在 gRPC Server 启动前启动，保证消费链路就绪
	mq.StartConsume()

	// ── 4. PProf 性能监控（固定端口 6060）───────────────────────────────────────
	port := config.Conf.Server.Agent.Port
	pkgpprof.StartPProfServer()
	log.Println("[agent] PProf 已启动，访问 http://localhost:6060/debug/pprof/")

	// ── 5. 启动 gRPC Server ───────────────────────────────────────────────────
	addr := fmt.Sprintf("0.0.0.0:%d", port)
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("[agent] 监听端口 %d 失败: %v", port, err)
	}

	s := grpc.NewServer()
	agent.RegisterAgentServiceServer(s, &service.AgentMicroservice{})
	log.Printf("[agent] gRPC Server 已注册，监听 %s", addr)

	go func() {
		if err = s.Serve(lis); err != nil {
			log.Fatalf("[agent] gRPC Serve 异常退出: %v", err)
		}
	}()

	// ── 6. 向 Etcd 注册服务 ───────────────────────────────────────────────────

	serviceAddr := fmt.Sprintf("agent:%d", port)

	leaseID, err := discovery.RegisterService("douyin/agent", serviceAddr, 10)
	if err != nil {
		log.Fatalf("[agent] 服务注册到 Etcd 失败: %v", err)
	}
	log.Printf("[agent] 服务已注册到 Etcd，key=douyin/agent，addr=%s，leaseID=%x", serviceAddr, leaseID)

	// ── 7. 优雅停机 ───────────────────────────────────────────────────────────

	graceful.Run("Agent Service", func(ctx context.Context) {
		if err = discovery.RevokeService(leaseID); err != nil {
			log.Printf("[agent] 撤销 Etcd 租约失败: %v", err)
		} else {
			log.Println("[agent] 已从 Etcd 下线")
		}

		stopped := make(chan struct{})
		go func() {
			s.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
			log.Println("[agent] gRPC Server 已优雅停止")
		case <-ctx.Done():
			s.Stop()
			log.Println("[agent] gRPC Server 已强制停止（超时）")
		}
	})
	var p comparable
}
