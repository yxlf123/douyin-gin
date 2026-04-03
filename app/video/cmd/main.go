package main

import (
	"context"
	"douyin-gin/app/video/internal/dal/db"
	"douyin-gin/pkg/rabbitmq"
	"fmt"
	"log"
	"net"

	"douyin-gin/app/video/internal/service"
	video "douyin-gin/idl/pb/video"
	"douyin-gin/pkg/cache"
	"douyin-gin/pkg/config"
	"douyin-gin/pkg/database"
	"douyin-gin/pkg/discovery"
	"douyin-gin/pkg/graceful"
	pkgpprof "douyin-gin/pkg/pprof"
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
	log.Println("[video] 配置加载成功")

	// ── 2. 初始化基础设施 ─────────────────────────────────────────────────────
	if err := database.InitDB(); err != nil {
		log.Fatalf("[video] MySQL 初始化失败: %v", err)
	}
	log.Println("[video] MySQL 连接成功")

	if err := discovery.InitEtcd(); err != nil {
		log.Fatalf("[video] Etcd 初始化失败: %v", err)
	}
	log.Println("[video] Etcd 连接成功")

	if err := snowflake.InitSnowflake(config.Conf.MachineID); err != nil {
		log.Fatalf("[video] Snowflake 初始化失败: %v", err)
	}
	log.Printf("[video] Snowflake 初始化成功，MachineID=%d", config.Conf.MachineID)
	if err := rabbitmq.InitRabbitMQ(); err != nil {
		log.Fatalf("[video] RabbitMQ 初始化失败: %v", err)
	}
	if err := cache.InitRedis(); err != nil {
		log.Fatalf("[video] Redis 初始化失败: %v", err)
	}
	log.Println("[video] Redis 连接成功（Cache-Aside 缓存）")

	err = db.Init()
	if err != nil {
		log.Fatalf("[video] DB 初始化失败: %v", err)
	}

	// ── 3. PProf 性能监控（固定端口 6060）───────────────────────────────────────
	port := config.Conf.Server.Video.Port
	pkgpprof.StartPProfServer()
	log.Println("[video] PProf 已启动，访问 http://localhost:6060/debug/pprof/")

	// ── 4. 启动 gRPC Server ───────────────────────────────────────────────────
	addr := fmt.Sprintf("0.0.0.0:%d", port)
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("[video] 监听端口 %d 失败: %v", port, err)
	}

	s := grpc.NewServer()
	video.RegisterVideoServiceServer(s, &service.VideoMicroservice{})
	log.Printf("[video] gRPC Server 已注册，监听 %s", addr)

	go func() {
		if err = s.Serve(lis); err != nil {
			log.Fatalf("[video] gRPC Serve 异常退出: %v", err)
		}
	}()

	// ── 5. 向 Etcd 注册服务 ───────────────────────────────────────────────────
	serviceAddr := fmt.Sprintf("video:%d", port)

	leaseID, err := discovery.RegisterService("douyin/video", serviceAddr, 10)
	if err != nil {
		log.Fatalf("[video] 服务注册到 Etcd 失败: %v", err)
	}
	log.Printf("[video] 服务已注册到 Etcd，key=douyin/video，addr=%s，leaseID=%x", serviceAddr, leaseID)

	// ── 6. 优雅停机 ───────────────────────────────────────────────────────────
	graceful.Run("Video Service", func(ctx context.Context) {
		// 先从 Etcd 摘除注册，停止接收新流量
		if err = discovery.RevokeService(leaseID); err != nil {
			log.Printf("[video] 撤销 Etcd 租约失败: %v", err)
		} else {
			log.Println("[video] 已从 Etcd 下线")
		}

		// 等待进行中 RPC 处理完毕
		stopped := make(chan struct{})
		go func() {
			s.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
			log.Println("[video] gRPC Server 已优雅停止")
		case <-ctx.Done():
			s.Stop()
			log.Println("[video] gRPC Server 已强制停止（超时）")
		}
	})
}
