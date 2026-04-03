package main

import (
	"context"
	"douyin-gin/app/interaction/internal/dal/db"
	"fmt"
	"log"
	"net"

	"douyin-gin/app/interaction/internal/mq"
	"douyin-gin/app/interaction/internal/service"
	interaction "douyin-gin/idl/pb/interaction"
	"douyin-gin/pkg/config"
	"douyin-gin/pkg/database"
	"douyin-gin/pkg/discovery"
	"douyin-gin/pkg/graceful"
	pkgpprof "douyin-gin/pkg/pprof"
	"douyin-gin/pkg/rabbitmq"
	"douyin-gin/pkg/snowflake"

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
	log.Println("[interaction] 配置加载成功")

	// ── 2. 初始化基础设施 ─────────────────────────────────────────────────────
	if err := database.InitDB(); err != nil {
		log.Fatalf("[interaction] MySQL 初始化失败: %v", err)
	}
	log.Println("[interaction] MySQL 连接成功")

	if err := discovery.InitEtcd(); err != nil {
		log.Fatalf("[interaction] Etcd 初始化失败: %v", err)
	}
	log.Println("[interaction] Etcd 连接成功")

	if err := snowflake.InitSnowflake(config.Conf.MachineID); err != nil {
		log.Fatalf("[interaction] Snowflake 初始化失败: %v", err)
	}
	log.Printf("[interaction] Snowflake 初始化成功，MachineID=%d", config.Conf.MachineID)

	// RabbitMQ 初始化（互动服务核心依赖）
	if err := rabbitmq.InitRabbitMQ(); err != nil {
		log.Fatalf("[interaction] RabbitMQ 初始化失败: %v", err)
	}
	log.Println("[interaction] RabbitMQ 连接成功")
	err = db.Init()
	if err != nil {
		log.Fatalf("[interaction] DB 初始化失败: %v", err)
	}

	// ── 3. 启动 MQ 消费者（必须在 gRPC Server 启动前启动，保证消息不积压）────
	mq.StartConsume()

	// ── 4. PProf 性能监控（固定端口 6060）───────────────────────────────────────
	port := config.Conf.Server.Interaction.Port
	pkgpprof.StartPProfServer()
	log.Println("[interaction] PProf 已启动，访问 http://localhost:6060/debug/pprof/")

	// ── 5. 启动 gRPC Server ───────────────────────────────────────────────────
	addr := fmt.Sprintf("0.0.0.0:%d", port)
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("[interaction] 监听端口 %d 失败: %v", port, err)
	}

	s := grpc.NewServer()
	interaction.RegisterInteractionServiceServer(s, &service.InteractionMicroservice{})
	log.Printf("[interaction] gRPC Server 已注册，监听 %s", addr)

	go func() {
		if err = s.Serve(lis); err != nil {
			log.Fatalf("[interaction] gRPC Serve 异常退出: %v", err)
		}
	}()

	// ── 6. 向 Etcd 注册服务 ───────────────────────────────────────────────────
	serviceAddr := fmt.Sprintf("interaction:%d", port)

	leaseID, err := discovery.RegisterService("douyin/interaction", serviceAddr, 10)
	if err != nil {
		log.Fatalf("[interaction] 服务注册到 Etcd 失败: %v", err)
	}
	log.Printf("[interaction] 服务已注册到 Etcd，key=douyin/interaction，addr=%s，leaseID=%x", serviceAddr, leaseID)

	// ── 7. 优雅停机 ───────────────────────────────────────────────────────────
	graceful.Run("Interaction Service", func(ctx context.Context) {
		if err = discovery.RevokeService(leaseID); err != nil {
			log.Printf("[interaction] 撤销 Etcd 租约失败: %v", err)
		} else {
			log.Println("[interaction] 已从 Etcd 下线")
		}

		stopped := make(chan struct{})
		go func() {
			s.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
			log.Println("[interaction] gRPC Server 已优雅停止")
		case <-ctx.Done():
			s.Stop()
			log.Println("[interaction] gRPC Server 已强制停止（超时）")
		}
	})
}
