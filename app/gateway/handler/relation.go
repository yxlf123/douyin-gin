package handler

import (
	"context"
	"net/http"
	"strconv"

	"douyin-gin/app/gateway/rpc"
	relation "douyin-gin/idl/pb/relation"
	user "douyin-gin/idl/pb/user"

	"github.com/gin-gonic/gin"
)

// SimpleUserVO 精简版用户视图对象，用于关注 / 粉丝列表展示。
// 只暴露前端渲染列表所需的最小字段，避免过度暴露敏感信息。
type SimpleUserVO struct {
	ID     int64  `json:"id"`
	Name   string `json:"name"`
	Avatar string `json:"avatar"`
}

// RelationAction 关注 / 取消关注
// POST /douyin/relation/action/
func RelationAction(c *gin.Context) {
	actorID, _ := c.Get("user_id")
	actorIDInt64, _ := actorID.(int64)

	toUserID, err := strconv.ParseInt(c.PostForm("to_user_id"), 10, 64)
	if err != nil || toUserID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"status_code": -1, "status_msg": "invalid to_user_id"})
		return
	}

	actionType, _ := strconv.Atoi(c.PostForm("action_type")) // 1-关注 2-取关

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	resp, err := rpc.RelationClient.RelationAction(ctx, &relation.RelationActionRequest{
		ActorId:    actorIDInt64,
		ToUserId:   toUserID,
		ActionType: int32(actionType),
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "RPC error: " + err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status_code": resp.StatusCode,
		"status_msg":  resp.StatusMsg,
	})
}

// FollowList 关注列表（BFF 聚合：ID 列表 → BatchGetUserInfo → SimpleUserVO[]）
// GET /douyin/relation/follow/list/
func FollowList(c *gin.Context) {
	actorID, _ := c.Get("user_id")
	actorIDInt64, _ := actorID.(int64)

	// 支持查看他人的关注列表，默认查自己
	targetUserID := actorIDInt64
	if uid := c.Query("user_id"); uid != "" {
		if parsed, err := strconv.ParseInt(uid, 10, 64); err == nil {
			targetUserID = parsed
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	// Step 1: 获取关注用户 ID 列表
	relResp, err := rpc.RelationClient.GetFollowList(ctx, &relation.GetFollowListRequest{
		UserId: targetUserID,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "RPC error: " + err.Error()})
		return
	}

	// Step 2: 边界判断——列表为空时直接返回，避免多余 RPC 调用
	if len(relResp.UserIdList) == 0 {
		c.JSON(http.StatusOK, gin.H{"status_code": 0, "status_msg": "success", "user_list": []SimpleUserVO{}})
		return
	}

	// Step 3: BatchGetUserInfo 批量拉取用户详情
	userResp, err := rpc.UserClient.BatchGetUserInfo(ctx, &user.BatchGetUserInfoRequest{
		UserIdList: relResp.UserIdList,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "batch user RPC error: " + err.Error()})
		return
	}

	// Step 4: 映射为 SimpleUserVO（数据裁剪，只取前端渲染列表所需字段）
	voList := make([]SimpleUserVO, 0, len(userResp.UserList))
	for _, u := range userResp.UserList {
		voList = append(voList, SimpleUserVO{
			ID:     u.Id,
			Name:   u.Name,
			Avatar: u.Avatar,
		})
	}

	c.JSON(http.StatusOK, gin.H{
		"status_code": 0,
		"status_msg":  "success",
		"user_list":   voList,
	})
}

// FollowerList 粉丝列表（BFF 聚合：ID 列表 → BatchGetUserInfo → SimpleUserVO[]）
// GET /douyin/relation/follower/list/
func FollowerList(c *gin.Context) {
	actorID, _ := c.Get("user_id")
	actorIDInt64, _ := actorID.(int64)

	targetUserID := actorIDInt64
	if uid := c.Query("user_id"); uid != "" {
		if parsed, err := strconv.ParseInt(uid, 10, 64); err == nil {
			targetUserID = parsed
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	// Step 1: 获取粉丝用户 ID 列表
	relResp, err := rpc.RelationClient.GetFollowerList(ctx, &relation.GetFollowerListRequest{
		UserId: targetUserID,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "RPC error: " + err.Error()})
		return
	}

	// Step 2: 边界判断
	if len(relResp.UserIdList) == 0 {
		c.JSON(http.StatusOK, gin.H{"status_code": 0, "status_msg": "success", "user_list": []SimpleUserVO{}})
		return
	}

	// Step 3: BatchGetUserInfo 批量拉取详情
	userResp, err := rpc.UserClient.BatchGetUserInfo(ctx, &user.BatchGetUserInfoRequest{
		UserIdList: relResp.UserIdList,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "batch user RPC error: " + err.Error()})
		return
	}

	// Step 4: 映射为 SimpleUserVO
	voList := make([]SimpleUserVO, 0, len(userResp.UserList))
	for _, u := range userResp.UserList {
		voList = append(voList, SimpleUserVO{
			ID:     u.Id,
			Name:   u.Name,
			Avatar: u.Avatar,
		})
	}

	c.JSON(http.StatusOK, gin.H{
		"status_code": 0,
		"status_msg":  "success",
		"user_list":   voList,
	})
}
