package middleware

import (
	"net/http"
	"strings"

	"douyin-gin/pkg/jwt"

	"github.com/gin-gonic/gin"
)

// extractToken 按优先级从请求中提取 JWT Token 字符串。
// 优先级：URL Query "token" > Post 表单 "token" > Authorization Header（自动去除 "Bearer " 前缀）。
func extractToken(c *gin.Context) string {
	if token := c.Query("token"); token != "" {
		return token
	}
	if token := c.PostForm("token"); token != "" {
		return token
	}
	if auth := c.GetHeader("Authorization"); auth != "" {
		return strings.TrimPrefix(auth, "Bearer ")
	}
	return ""
}

// AuthMiddleware 强制 JWT 鉴权中间件。
// Token 缺失或非法均返回 HTTP 401 并终止请求链（c.Abort）。
// 鉴权通过后将 UserID 写入 context key "user_id"，供下游 Handler 读取。
func AuthMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		token := extractToken(c)
		if token == "" {
			c.JSON(http.StatusUnauthorized, gin.H{
				"status_code": 401,
				"status_msg":  "Unauthorized: token is missing",
			})
			c.Abort()
			return
		}

		claims, err := jwt.ParseToken(token)
		if err != nil {
			c.JSON(http.StatusUnauthorized, gin.H{
				"status_code": 401,
				"status_msg":  "Unauthorized: " + err.Error(),
			})
			c.Abort()
			return
		}

		// 将解析出的 UserID 注入 context，供后续 Handler 通过 c.Get("user_id") 读取
		c.Set("user_id", claims.UserID)
		c.Next()
	}
}

// SoftAuthMiddleware 软鉴权中间件（游客兼容模式）。
// 有合法 Token → 解析 UserID 写入 context；无 Token 或非法 → user_id=0，绝不 Abort。
// 适用于视频流等允许游客访问，但登录用户有差异化体验的接口。
func SoftAuthMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		token := extractToken(c)
		if token != "" {
			if claims, err := jwt.ParseToken(token); err == nil {
				c.Set("user_id", claims.UserID)
				c.Next()
				return
			}
			// Token 存在但非法（过期/伪造）→ 以游客身份放行
		}
		// 无 Token 或非法，游客身份 user_id=0
		c.Set("user_id", int64(0))
		c.Next()
	}
}
