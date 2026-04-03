package main

import (
	"context"
	"douyin-gin/app/user/internal/dal/db"
	"fmt"
	"log"
	"net"

	"douyin-gin/app/user/internal/service"
	user "douyin-gin/idl/pb/user"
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
	log.Println("[user] 配置加载成功")

	// ── 2. 初始化基础设施 ─────────────────────────────────────────────────────
	if err := database.InitDB(); err != nil {
		log.Fatalf("[user] MySQL 初始化失败: %v", err)
	}
	log.Println("[user] MySQL 连接成功")

	if err := discovery.InitEtcd(); err != nil {
		log.Fatalf("[user] Etcd 初始化失败: %v", err)
	}
	log.Println("[user] Etcd 连接成功")

	// 雪花算法 MachineID 来自配置，集群部署时每节点必须唯一
	if err := snowflake.InitSnowflake(config.Conf.MachineID); err != nil {
		log.Fatalf("[user] Snowflake 初始化失败: %v", err)
	}
	log.Printf("[user] Snowflake 初始化成功，MachineID=%d", config.Conf.MachineID)
	if err := cache.InitRedis(); err != nil {
		log.Fatalf("[user] Redis 初始化失败: %v", err)
	}
	log.Println("[user] Redis 连接成功（Cache-Aside 缓存）")
	err = db.Init()
	if err != nil {
		log.Fatalf("[user] DB 初始化失败: %v", err)
	}

	// ── 3. PProf 性能监控（固定端口 6060）───────────────────────────────────────
	port := config.Conf.Server.User.Port
	pkgpprof.StartPProfServer()
	log.Println("[user] PProf 已启动，访问 http://localhost:6060/debug/pprof/")

	// ── 4. 启动 gRPC Server ───────────────────────────────────────────────────
	addr := fmt.Sprintf("0.0.0.0:%d", port)
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("[user] 监听端口 %d 失败: %v", port, err)
	}

	s := grpc.NewServer()
	user.RegisterUserServiceServer(s, &service.UserMicroservice{})
	log.Printf("[user] gRPC Server 已注册，监听 %s", addr)

	// 在独立 goroutine 中启动 gRPC，不阻塞主线程
	go func() {
		if err = s.Serve(lis); err != nil {
			log.Fatalf("[user] gRPC Serve 异常退出: %v", err)
		}
	}()

	// ── 5. 向 Etcd 注册服务（绑定租约，自动心跳保活）─────────────────────────
	serviceAddr := fmt.Sprintf("user:%d", port)

	leaseID, err := discovery.RegisterService("douyin/user", serviceAddr, 10)
	if err != nil {
		log.Fatalf("[user] 服务注册到 Etcd 失败: %v", err)
	}
	log.Printf("[user] 服务已注册到 Etcd，key=douyin/user，addr=%s，leaseID=%x", serviceAddr, leaseID)

	// ── 6. 阻塞等待退出信号，并优雅停机 ──────────────────────────────────────
	graceful.Run("User Service", func(ctx context.Context) {
		// 先从 Etcd 摘除服务注册，让负载均衡不再将流量路由到本实例
		if err = discovery.RevokeService(leaseID); err != nil {
			log.Printf("[user] 撤销 Etcd 租约失败: %v", err)
		} else {
			log.Println("[user] 已从 Etcd 下线")
		}

		// 等待进行中的 RPC 全部完成后停止 gRPC Server
		// 若超过 graceful 超时（10s），调用方会放弃，此处 GracefulStop 仍会继续直到完成
		stopped := make(chan struct{})
		go func() {
			s.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
			log.Println("[user] gRPC Server 已优雅停止")
		case <-ctx.Done():
			// context 超时，强制关停
			s.Stop()
			log.Println("[user] gRPC Server 已强制停止（超时）")
		}
	})
}
