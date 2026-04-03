package router

import (
	"douyin-gin/app/gateway/handler"
	"douyin-gin/app/gateway/middleware"

	"github.com/gin-gonic/gin"
)

// InitRouter 初始化并返回配置好中间件和路由的 Gin 引擎。
func InitRouter() *gin.Engine {
	r := gin.Default()

	// 全局中间件：CORS（必须在路由注册前挂载）
	r.Use(middleware.CORS())

	douyin := r.Group("/douyin")

	// ── 公开路由（无需鉴权）──────────────────────────────────────────────────
	userPub := douyin.Group("/user")
	{
		userPub.POST("/register/", handler.Register)
		userPub.POST("/login/", handler.Login)
	}

	// 视频流：软鉴权
	douyin.GET("/feed/", middleware.SoftAuthMiddleware(), handler.Feed)

	// 评论列表：公开只读
	douyin.GET("/comment/list/", handler.CommentList)

	// ── 强制 JWT 鉴权分组 ─────────────────────────────────────────────────────
	auth := douyin.Group("", middleware.AuthMiddleware())
	{
		auth.GET("/user/", handler.GetUserInfo)

		publish := auth.Group("/publish")
		{
			publish.GET("/presigned_url/", handler.GetPresignedURL)
			publish.POST("/action/", handler.PublishAction)
			publish.GET("/list/", handler.PublishList)
		}

		favorite := auth.Group("/favorite")
		{
			favorite.POST("/action/", handler.FavoriteAction)
			favorite.GET("/list/", handler.FavoriteList)
		}

		auth.POST("/comment/action/", handler.CommentAction)

		relation := auth.Group("/relation")
		{
			relation.POST("/action/", handler.RelationAction)
			relation.GET("/follow/list/", handler.FollowList)
			relation.GET("/follower/list/", handler.FollowerList)
		}
	}

	return r
}
