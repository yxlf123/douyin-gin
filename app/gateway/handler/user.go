package handler

import (
	"context"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"douyin-gin/app/gateway/rpc"
	interaction "douyin-gin/idl/pb/interaction"
	relation "douyin-gin/idl/pb/relation"
	user "douyin-gin/idl/pb/user"
	video "douyin-gin/idl/pb/video"

	"github.com/gin-gonic/gin"
)

// rpcTimeout 所有 gRPC 调用的统一超时，防止后端卡死导致网关堆积请求。
const rpcTimeout = 3 * time.Second


// Register 用户注册 Handler
// POST /douyin/user/register/
func Register(c *gin.Context) {
	username := c.Query("username")
	if username == "" {
		username = c.PostForm("username")
	}
	password := c.Query("password")
	if password == "" {
		password = c.PostForm("password")
	}

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	resp, err := rpc.UserClient.Register(ctx, &user.RegisterRequest{
		Username: username,
		Password: password,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"status_code": -1,
			"status_msg":  "RPC error: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status_code": resp.StatusCode,
		"status_msg":  resp.StatusMsg,
		"user_id":     resp.UserId,
		"token":       resp.Token,
	})
}

// Login 用户登录 Handler
// POST /douyin/user/login/
func Login(c *gin.Context) {
	username := c.Query("username")
	if username == "" {
		username = c.PostForm("username")
	}
	password := c.Query("password")
	if password == "" {
		password = c.PostForm("password")
	}

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	resp, err := rpc.UserClient.Login(ctx, &user.LoginRequest{
		Username: username,
		Password: password,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"status_code": -1,
			"status_msg":  "RPC error: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status_code": resp.StatusCode,
		"status_msg":  resp.StatusMsg,
		"user_id":     resp.UserId,
		"token":       resp.Token,
	})
}

// GetUserInfo 获取单个用户信息 Handler（BFF 聚合模式）
// GET /douyin/user/
//
// 聚合流程（并发执行，非核心失败优雅降级）：
//  1. UserClient.GetUserInfo          → 基础信息（核心，失败 → 500）
//  2. RelationClient.IsFollowing      → IsFollow
//  3. RelationClient.GetFollowList    → FollowCount   = len(list)
//  4. RelationClient.GetFollowerList  → FollowerCount = len(list)
//  5. InteractionClient.GetFavoriteList → FavoriteCount = len(list)
//  6. VideoClient.GetPublishList      → WorkCount = len(list)，并取视频 ID 列表
//     └── InteractionClient.GetVideoFavoriteCount → TotalFavorited = sum(favorite_count)
func GetUserInfo(c *gin.Context) {
	// ── 解析参数 ──────────────────────────────────────────────────────────────
	userIDStr := c.Query("user_id")
	userID, err := strconv.ParseInt(userIDStr, 10, 64)
	if err != nil || userID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"status_code": -1, "status_msg": "invalid user_id"})
		return
	}

	actorID, _ := c.Get("user_id")
	actorIDInt64, _ := actorID.(int64)

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	// ── Step 1: 核心基础信息（失败直接 500）────────────────────────────────────
	baseResp, err := rpc.UserClient.GetUserInfo(ctx, &user.GetUserInfoRequest{
		UserId:  userID,
		ActorId: actorIDInt64,
	})
	if err != nil || baseResp.User == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "RPC error: " + err.Error()})
		return
	}
	u := baseResp.User // 后续各步骤直接修改此指针的字段

	// ── Step 2~5: 并发补全社交与互动数据（失败只 log，不影响返回）──────────────
	var wg sync.WaitGroup

	// 2. IsFollow：仅登录用户才需要查（游客 actorID=0 默认 false）
	if actorIDInt64 > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := rpc.RelationClient.IsFollowing(ctx, &relation.IsFollowingRequest{
				ActorId:  actorIDInt64,
				TargetId: userID,
			})
			if err != nil {
				log.Printf("[handler/GetUserInfo] IsFollowing RPC failed: %v", err)
				return
			}
			u.IsFollow = resp.IsFollowing
		}()
	}

	// 3. FollowCount（关注数）= 关注列表长度
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp, err := rpc.RelationClient.GetFollowList(ctx, &relation.GetFollowListRequest{
			UserId: userID,
		})
		if err != nil {
			log.Printf("[handler/GetUserInfo] GetFollowList RPC failed: %v", err)
			return
		}
		u.FollowCount = int64(len(resp.UserIdList))
	}()

	// 4. FollowerCount（粉丝数）= 粉丝列表长度
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp, err := rpc.RelationClient.GetFollowerList(ctx, &relation.GetFollowerListRequest{
			UserId: userID,
		})
		if err != nil {
			log.Printf("[handler/GetUserInfo] GetFollowerList RPC failed: %v", err)
			return
		}
		u.FollowerCount = int64(len(resp.UserIdList))
	}()

	// 5. FavoriteCount（点赞过的视频数）= 喜欢列表长度
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp, err := rpc.InteractionClient.GetFavoriteList(ctx, &interaction.GetFavoriteListRequest{
			UserId: userID,
		})
		if err != nil {
			log.Printf("[handler/GetUserInfo] GetFavoriteList RPC failed: %v", err)
			return
		}
		u.FavoriteCount = int64(len(resp.VideoIdList))
	}()

	// 6. WorkCount（作品数）& TotalFavorited（获赞总数）
	//    步骤 A：先请求发布列表得到视频 ID
	//    步骤 B：用视频 ID 批量查点赞数并累加
	wg.Add(1)
	go func() {
		defer wg.Done()

		// Step 6A：获取用户发布的视频列表
		publishResp, err := rpc.VideoClient.GetPublishList(ctx, &video.GetPublishListRequest{
			UserId:  userID,
			ActorId: actorIDInt64,
		})
		if err != nil {
			log.Printf("[handler/GetUserInfo] GetPublishList RPC failed: %v", err)
			return
		}
		u.WorkCount = int64(len(publishResp.VideoList))

		// Step 6B：若有视频，批量查点赞数并累加
		if len(publishResp.VideoList) == 0 {
			return
		}
		videoIDs := make([]int64, 0, len(publishResp.VideoList))
		for _, v := range publishResp.VideoList {
			videoIDs = append(videoIDs, v.Id)
		}

		favCountResp, err := rpc.InteractionClient.GetVideoFavoriteCount(ctx, &interaction.GetVideoFavoriteCountRequest{
			VideoIdList: videoIDs,
			ActorId:     0, // 聚合总点赞数，无需判断 is_favorite
		})
		if err != nil {
			log.Printf("[handler/GetUserInfo] GetVideoFavoriteCount RPC failed: %v", err)
			return
		}
		var total int64
		for _, item := range favCountResp.Items {
			total += item.FavoriteCount
		}
		u.TotalFavorited = total
	}()

	// 等待所有并发任务完成
	wg.Wait()

	c.JSON(http.StatusOK, gin.H{
		"status_code": baseResp.StatusCode,
		"status_msg":  baseResp.StatusMsg,
		"user":        u,
	})
}

