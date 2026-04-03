package rpc

import (
	"context"
	"fmt"
	"log"

	agent "douyin-gin/idl/pb/agent"
	interaction "douyin-gin/idl/pb/interaction"
	relation "douyin-gin/idl/pb/relation"
	user "douyin-gin/idl/pb/user"
	video "douyin-gin/idl/pb/video"
	"douyin-gin/pkg/config"
	"douyin-gin/pkg/discovery"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	gresolver "google.golang.org/grpc/resolver"
)

// ─────────────────────────────────────────────────────────────────────────────
//  全局 gRPC 客户端单例
// ─────────────────────────────────────────────────────────────────────────────

var (
	UserClient        user.UserServiceClient
	VideoClient       video.VideoServiceClient
	RelationClient    relation.RelationServiceClient
	InteractionClient interaction.InteractionServiceClient
	AgentClient       agent.AgentServiceClient // 智能推荐服务
)

// ─────────────────────────────────────────────────────────────────────────────
//  初始化入口
// ─────────────────────────────────────────────────────────────────────────────

// InitRpcClients 初始化所有下游微服务的 gRPC 客户端连接。
func InitRpcClients() error {
	builder, err := discovery.NewEtcdResolver()
	if err != nil {
		return fmt.Errorf("rpc: failed to create etcd resolver: %w", err)
	}

	services := []struct {
		key      string
		register func(*grpc.ClientConn)
	}{
		{"douyin/user", func(c *grpc.ClientConn) { UserClient = user.NewUserServiceClient(c) }},
		{"douyin/video", func(c *grpc.ClientConn) { VideoClient = video.NewVideoServiceClient(c) }},
		{"douyin/relation", func(c *grpc.ClientConn) { RelationClient = relation.NewRelationServiceClient(c) }},
		{"douyin/interaction", func(c *grpc.ClientConn) { InteractionClient = interaction.NewInteractionServiceClient(c) }},
		{"douyin/agent", func(c *grpc.ClientConn) { AgentClient = agent.NewAgentServiceClient(c) }},
	}

	// errgroup 并行建连：5 个 gRPC 客户端同时初始化，启动耗时 5×RTT → 1×RTT。
	// 所有客户端缺一不可，任一连接失败 → 快速中止启动。
	eg, _ := errgroup.WithContext(context.Background())
	for _, svc := range services {
		svc := svc // 捕获循环变量，避免闭包引用同一个 svc
		eg.Go(func() error {
			if err := initClient(svc.key, svc.register, builder); err != nil {
				return fmt.Errorf("rpc: %s client: %w", svc.key, err)
			}
			return nil
		})
	}
	if err = eg.Wait(); err != nil {
		return err
	}

	log.Println("[rpc] 所有 gRPC 客户端并行初始化成功（含 Agent 服务）")
	return nil
}

// initClient 通用的 gRPC 连接建立函数。
func initClient(svcKey string, register func(*grpc.ClientConn), builder gresolver.Builder) error {
	target := "etcd:///" + svcKey

	conn, err := grpc.NewClient(
		target,
		grpc.WithResolvers(builder),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultServiceConfig(`{"loadBalancingPolicy":"round_robin"}`),
	)
	if err != nil {
		return fmt.Errorf("grpc.NewClient(%q) failed: %w", target, err)
	}

	conn.Connect()
	register(conn)
	log.Printf("[rpc] %s client 已初始化，target=%s", svcKey, target)
	return nil
}

// ─────────────────────────────────────────────────────────────────────────────
//  辅助函数（调试用）
// ─────────────────────────────────────────────────────────────────────────────

func userServiceAddr() string {
	return fmt.Sprintf("127.0.0.1:%d", config.Conf.Server.User.Port)
}
