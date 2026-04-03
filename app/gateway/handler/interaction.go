package handler

import (
	"context"
	"log"
	"net/http"
	"strconv"
	"sync"

	"douyin-gin/app/gateway/rpc"
	interaction "douyin-gin/idl/pb/interaction"
	user "douyin-gin/idl/pb/user"
	video "douyin-gin/idl/pb/video"

	"github.com/gin-gonic/gin"
)

// SimpleVideoVO 精简视频视图对象，用于喜欢列表展示。
type SimpleVideoVO struct {
	ID            int64  `json:"id"`
	CoverURL      string `json:"cover_url"`
	FavoriteCount int64  `json:"favorite_count"`
}

// CommentVO 评论视图对象，嵌入评论者的精简用户信息。
type CommentVO struct {
	ID         int64  `json:"id"`
	Content    string `json:"content"`
	CreateDate string `json:"create_date"`
	User       struct {
		ID     int64  `json:"id"`
		Name   string `json:"name"`
		Avatar string `json:"avatar"`
	} `json:"user"`
}

// FavoriteAction 点赞 / 取消点赞
// POST /douyin/favorite/action/
func FavoriteAction(c *gin.Context) {
	actorID, _ := c.Get("user_id")
	userID, _ := actorID.(int64)

	videoID, err := strconv.ParseInt(c.PostForm("video_id"), 10, 64)
	if err != nil || videoID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"status_code": -1, "status_msg": "invalid video_id"})
		return
	}

	actionType, _ := strconv.Atoi(c.PostForm("action_type")) // 1-点赞 2-取消

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	resp, err := rpc.InteractionClient.FavoriteAction(ctx, &interaction.FavoriteActionRequest{
		UserId:     userID,
		VideoId:    videoID,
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

// FavoriteList 喜欢列表（BFF 聚合：并发拉视频封面 + 点赞数 → SimpleVideoVO[]）
// GET /douyin/favorite/list/
func FavoriteList(c *gin.Context) {
	actorID, _ := c.Get("user_id")
	userID, _ := actorID.(int64)

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	// Step 1: 获取用户喜欢的视频 ID 列表
	favResp, err := rpc.InteractionClient.GetFavoriteList(ctx, &interaction.GetFavoriteListRequest{
		UserId: userID,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "RPC error: " + err.Error()})
		return
	}

	// Step 2: 边界判断
	if len(favResp.VideoIdList) == 0 {
		c.JSON(http.StatusOK, gin.H{"status_code": 0, "status_msg": "success", "video_list": []SimpleVideoVO{}})
		return
	}
	videoIDs := favResp.VideoIdList

	// Step 3: 并发拉取视频元数据和点赞数（任一失败仅打日志，保持默认值）
	var (
		videoMap = make(map[int64]*video.Video)
		favMap   = make(map[int64]int64) // video_id → favorite_count
		wg       sync.WaitGroup
	)

	wg.Add(1)
	go func() {
		defer wg.Done()
		resp, err := rpc.VideoClient.BatchGetVideoByIDs(ctx, &video.BatchGetVideoByIDsRequest{
			VideoIdList: videoIDs,
		})
		if err != nil {
			log.Printf("[handler/FavoriteList] BatchGetVideoByIDs failed: %v", err)
			return
		}
		for _, v := range resp.VideoList {
			videoMap[v.Id] = v
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		resp, err := rpc.InteractionClient.GetVideoFavoriteCount(ctx, &interaction.GetVideoFavoriteCountRequest{
			VideoIdList: videoIDs,
			ActorId:     userID,
		})
		if err != nil {
			log.Printf("[handler/FavoriteList] GetVideoFavoriteCount failed: %v", err)
			return
		}
		for _, item := range resp.Items {
			favMap[item.VideoId] = item.FavoriteCount
		}
	}()

	wg.Wait()

	// Step 4: 按原始点赞顺序组装 SimpleVideoVO
	voList := make([]SimpleVideoVO, 0, len(videoIDs))
	for _, id := range videoIDs {
		vo := SimpleVideoVO{ID: id}
		if v, ok := videoMap[id]; ok {
			vo.CoverURL = v.CoverUrl
		}
		vo.FavoriteCount = favMap[id]
		voList = append(voList, vo)
	}

	c.JSON(http.StatusOK, gin.H{
		"status_code": 0,
		"status_msg":  "success",
		"video_list":  voList,
	})
}

// CommentAction 发布 / 删除评论
// POST /douyin/comment/action/
func CommentAction(c *gin.Context) {
	actorID, _ := c.Get("user_id")
	userID, _ := actorID.(int64)

	videoID, err := strconv.ParseInt(c.PostForm("video_id"), 10, 64)
	if err != nil || videoID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"status_code": -1, "status_msg": "invalid video_id"})
		return
	}

	actionType, _ := strconv.Atoi(c.PostForm("action_type")) // 1-发评论 2-删评论
	commentText := c.PostForm("comment_text")
	commentID, _ := strconv.ParseInt(c.PostForm("comment_id"), 10, 64)

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	resp, err := rpc.InteractionClient.CommentAction(ctx, &interaction.CommentActionRequest{
		UserId:      userID,
		VideoId:     videoID,
		ActionType:  int32(actionType),
		CommentText: commentText,
		CommentId:   commentID,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "RPC error: " + err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status_code": resp.StatusCode,
		"status_msg":  resp.StatusMsg,
		"comment":     resp.Comment,
	})
}

// CommentList 获取视频评论列表（BFF 聚合：评论 + 评论者详情 → CommentVO[]）
// GET /douyin/comment/list/
func CommentList(c *gin.Context) {
	videoID, err := strconv.ParseInt(c.Query("video_id"), 10, 64)
	if err != nil || videoID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"status_code": -1, "status_msg": "invalid video_id"})
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	// Step 1: 获取视频评论列表
	commentResp, err := rpc.InteractionClient.GetCommentList(ctx, &interaction.GetCommentListRequest{
		VideoId: videoID,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "RPC error: " + err.Error()})
		return
	}

	// Step 2: 边界判断
	if len(commentResp.CommentList) == 0 {
		c.JSON(http.StatusOK, gin.H{"status_code": 0, "status_msg": "success", "comment_list": []CommentVO{}})
		return
	}

	// Step 3: 提取评论者 UserID 并去重
	authorIDSet := make(map[int64]struct{}, len(commentResp.CommentList))
	for _, cm := range commentResp.CommentList {
		authorIDSet[cm.UserId] = struct{}{}
	}
	authorIDs := make([]int64, 0, len(authorIDSet))
	for id := range authorIDSet {
		authorIDs = append(authorIDs, id)
	}

	// Step 4: BatchGetUserInfo 批量拉取评论者详情
	userResp, err := rpc.UserClient.BatchGetUserInfo(ctx, &user.BatchGetUserInfoRequest{
		UserIdList: authorIDs,
	})
	if err != nil {
		// 非核心数据，仅打日志，评论者名称降级为空字符串
		log.Printf("[handler/CommentList] BatchGetUserInfo failed: %v", err)
	}

	// 构建 user_id → User 映射表
	userMap := make(map[int64]*user.User, len(userResp.GetUserList()))
	for _, u := range userResp.GetUserList() {
		userMap[u.Id] = u
	}

	// Step 5: 组装 CommentVO 列表
	voList := make([]CommentVO, 0, len(commentResp.CommentList))
	for _, cm := range commentResp.CommentList {
		vo := CommentVO{
			ID:         cm.Id,
			Content:    cm.Content,
			CreateDate: cm.CreateDate,
		}
		if u, ok := userMap[cm.UserId]; ok {
			vo.User.ID = u.Id
			vo.User.Name = u.Name
			vo.User.Avatar = u.Avatar
		}
		voList = append(voList, vo)
	}

	c.JSON(http.StatusOK, gin.H{
		"status_code":  0,
		"status_msg":   "success",
		"comment_list": voList,
	})
}
