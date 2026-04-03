package main

import (
	"context"
	"douyin-gin/pkg/config"
	"douyin-gin/pkg/discovery"
	"douyin-gin/pkg/graceful"
	pkgpprof "douyin-gin/pkg/pprof"
	"fmt"
	"log"
	"net/http"

	"douyin-gin/app/gateway/router"
	"douyin-gin/app/gateway/rpc"
)

func main() {
	// 尝试加载当前目录下的 config (Docker 环境)
	err := config.Init("./config")
	if err != nil {
		// 如果找不到，尝试加载本地开发环境的路径
		err = config.Init("../../../config")
		if err != nil {
			log.Fatalf("配置加载失败: %v", err)
		}
	}
	log.Println("[gateway] 配置加载成功")
	if err := discovery.InitEtcd(); err != nil {
		log.Fatalf("[gateway] Etcd 初始化失败: %v", err)
	}
	log.Println("[gateway] Etcd 连接成功")
	if err := rpc.InitRpcClients(); err != nil {
		log.Fatalf("[gateway] gRPC 客户端初始化失败: %v", err)
	}
	// ── 3. PProf 性能监控（固定端口 6060）───────────────────────────────────
	pkgpprof.StartPProfServer()
	log.Println("[gateway] PProf 已启动，访问 http://localhost:6060/debug/pprof/")

	r := router.InitRouter()

	addr := fmt.Sprintf(":%d", config.Conf.Server.Gateway.Port)
	srv := &http.Server{
		Addr:    addr,
		Handler: r,
	}
	go func() {
		log.Printf("[gateway] HTTP Server 启动，监听 %s", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[gateway] ListenAndServe 失败: %v", err)
		}
	}()
	graceful.Run("Gateway", func(ctx context.Context) {
		if err := srv.Shutdown(ctx); err != nil {
			log.Printf("Gateway shutdown error: %v", err)
		}
	})
}
