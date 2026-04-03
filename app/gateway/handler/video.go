package handler

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"douyin-gin/app/gateway/rpc"
	agent "douyin-gin/idl/pb/agent"
	interaction "douyin-gin/idl/pb/interaction"
	user "douyin-gin/idl/pb/user"
	video "douyin-gin/idl/pb/video"
	"douyin-gin/pkg/config"
	"douyin-gin/pkg/storage"

	"github.com/gin-gonic/gin"
)

// ─────────────────────────────────────────────────────────────────
//  BFF 聚合响应结构体（未变，此处保留定义）
// ─────────────────────────────────────────────────────────────────

// VideoVO 是 Gateway 对前端暴露的视频视图对象。
type VideoVO struct {
	ID            int64   `json:"id"`
	Author        *UserVO `json:"author"`
	PlayURL       string  `json:"play_url"`
	CoverURL      string  `json:"cover_url"`
	FavoriteCount int64   `json:"favorite_count"`
	CommentCount  int64   `json:"comment_count"`
	IsFavorite    bool    `json:"is_favorite"`
	Title         string  `json:"title"`
}

// UserVO 精简版的用户信息，嵌入到 VideoVO 的 Author 字段中。
type UserVO struct {
	ID              int64  `json:"id"`
	Name            string `json:"name"`
	Avatar          string `json:"avatar"`
	BackgroundImage string `json:"background_image"`
	Signature       string `json:"signature"`
	FollowCount     int64  `json:"follow_count"`
	FollowerCount   int64  `json:"follower_count"`
	IsFollow        bool   `json:"is_follow"`
}

// ─────────────────────────────────────────────────────────────────
//  Feed — 接入 Agent 智能推荐的 BFF 聚合模式
// ─────────────────────────────────────────────────────────────────

// Feed 视频流 Handler（软鉴权，游客可访问）
// GET /douyin/feed/
//
// 推荐 + 聚合流程：
//  1. AgentClient.GetRecommendFeed        → video_id_list（核心，失败 → 500）
//  2. VideoClient.BatchGetVideoByIDs       → 视频元数据（核心，失败 → 500）
//  3. WaitGroup 并发（非核心，失败仅 log + 降级填默认值）:
//     3a. UserClient.BatchGetUserInfo        → 作者详情
//     3b. InteractionClient.GetVideoFavoriteCount → 点赞数 + is_favorite
//  4. 组装 VideoVO 列表返回前端
func Feed(c *gin.Context) {
	var latestTime int64
	if lt := c.Query("latest_time"); lt != "" {
		latestTime, _ = strconv.ParseInt(lt, 10, 64)
	}

	actorID, _ := c.Get("user_id")
	actorIDInt64, _ := actorID.(int64)

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	// ── Step 1: 调用 Agent 推荐服务，获取智能排序后的 video_id_list ──────────
	agentResp, err := rpc.AgentClient.GetRecommendFeed(ctx, &agent.GetRecommendFeedRequest{
		UserId:     actorIDInt64,
		LatestTime: latestTime,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "agent RPC error: " + err.Error()})
		return
	}
	if len(agentResp.VideoIdList) == 0 {
		c.JSON(http.StatusOK, gin.H{"status_code": 0, "status_msg": "success", "video_list": []VideoVO{}})
		return
	}

	// ── Step 2: 用 video_id_list 批量拉取视频元数据 ───────────────────────────
	batchResp, err := rpc.VideoClient.BatchGetVideoByIDs(ctx, &video.BatchGetVideoByIDsRequest{
		VideoIdList: agentResp.VideoIdList,
		ActorId:     actorIDInt64,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "video batch RPC error: " + err.Error()})
		return
	}

	// 关键：数据库批量查询可能打乱顺序，用 Map 映射后按原始推荐顺序重排，
	// 保持 Agent 精心设计的呈现顺序不被破坏。
	videoMap := make(map[int64]*video.Video, len(batchResp.VideoList))
	for _, v := range batchResp.VideoList {
		videoMap[v.Id] = v
	}
	// 按 agent 返回的 ID 顺序重排
	orderedVideos := make([]*video.Video, 0, len(agentResp.VideoIdList))
	for _, id := range agentResp.VideoIdList {
		if v, ok := videoMap[id]; ok {
			orderedVideos = append(orderedVideos, v)
		}
	}

	if len(orderedVideos) == 0 {
		c.JSON(http.StatusOK, gin.H{"status_code": 0, "status_msg": "success", "video_list": []VideoVO{}})
		return
	}

	// ── Step 3: 提取去重的 authorIDs 和 videoIDs ──────────────────────────────
	authorIDSet := make(map[int64]struct{}, len(orderedVideos))
	videoIDs := make([]int64, 0, len(orderedVideos))
	for _, v := range orderedVideos {
		authorIDSet[v.AuthorId] = struct{}{}
		videoIDs = append(videoIDs, v.Id)
	}
	authorIDs := make([]int64, 0, len(authorIDSet))
	for id := range authorIDSet {
		authorIDs = append(authorIDs, id)
	}

	// ── Step 4: WaitGroup 并发聚合作者详情 + 点赞数据（非核心，失败仅 log 降级）──
	var (
		userMap    = make(map[int64]*user.User)
		favInfoMap = make(map[int64]*interaction.VideoFavoriteInfo)
		wg         sync.WaitGroup
	)

	wg.Add(2)

	// 3a. 作者详情（失败 → author 字段为 nil，前端展示占位信息即可）
	go func() {
		defer wg.Done()
		resp, err := rpc.UserClient.BatchGetUserInfo(ctx, &user.BatchGetUserInfoRequest{
			UserIdList: authorIDs,
		})
		if err != nil {
			log.Printf("[feed] BatchGetUserInfo 降级: %v", err)
			return
		}
		for _, u := range resp.UserList {
			userMap[u.Id] = u
		}
	}()

	// 3b. 点赞数据（失败 → favorite_count=0, is_favorite=false）
	go func() {
		defer wg.Done()
		resp, err := rpc.InteractionClient.GetVideoFavoriteCount(ctx, &interaction.GetVideoFavoriteCountRequest{
			VideoIdList: videoIDs,
			ActorId:     actorIDInt64,
		})
		if err != nil {
			log.Printf("[feed] GetVideoFavoriteCount 降级: %v", err)
			return
		}
		for _, item := range resp.Items {
			favInfoMap[item.VideoId] = item
		}
	}()

	wg.Wait() // 等待两个 goroutine 都完成（无论成功或失败）再组装 VO

	// ── Step 5: 组装 VideoVO，严格按推荐顺序输出 ─────────────────────────────
	voList := make([]VideoVO, 0, len(orderedVideos))
	for _, v := range orderedVideos {
		vo := VideoVO{
			ID:       v.Id,
			PlayURL:  v.PlayUrl,
			CoverURL: v.CoverUrl,
			Title:    v.Title,
		}
		if u, ok := userMap[v.AuthorId]; ok {
			vo.Author = &UserVO{
				ID:              u.Id,
				Name:            u.Name,
				Avatar:          u.Avatar,
				BackgroundImage: u.BackgroundImage,
				Signature:       u.Signature,
				FollowCount:     u.FollowCount,
				FollowerCount:   u.FollowerCount,
				IsFollow:        false, // 待 Relation 服务阶段填充
			}
		}
		if fav, ok := favInfoMap[v.Id]; ok {
			vo.FavoriteCount = fav.FavoriteCount
			vo.IsFavorite = fav.IsFavorite
		}
		voList = append(voList, vo)
	}

	c.JSON(http.StatusOK, gin.H{
		"status_code": 0,
		"status_msg":  "success",
		"video_list":  voList,
	})
}

// ─────────────────────────────────────────────────────────────────
//  其他 Video Handler（保持不变）
// ─────────────────────────────────────────────────────────────────

// GetPresignedURL 获取 MinIO 视频和封面的直传预签名 URL。
// GET /douyin/publish/presigned_url/
//
// 流程：
//  1. 根据 user_id + 当前时间戳构造 object_prefix（唯一前缀，防止文件名冲突）
//  2. 调用 storage.GeneratePresignedURL 生成视频（.mp4）和封面（.jpg）两个 PUT URL
//  3. 将两个 URL 和 object_prefix 返回前端
//  4. 前端使用 PUT 请求直传 MinIO 后，携带 object_prefix 调用 /publish/action/ 完成发布
func GetPresignedURL(c *gin.Context) {
	actorID, _ := c.Get("user_id")
	userID, _ := actorID.(int64)

	// 构造唯一对象前缀：videos/{user_id}/{unix_ms}
	objectPrefix := fmt.Sprintf("videos/%d/%d", userID, time.Now().UnixMilli())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	bucket := config.Conf.MinIO.BucketName
	expires := 15 * time.Minute // 预签名 URL 有效期 15 分钟

	// 生成视频文件的 PUT 预签名 URL
	videoUploadURL, err := storage.GeneratePresignedURL(ctx, bucket, objectPrefix+".mp4", expires)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "生成视频上传凭证失败: " + err.Error()})
		return
	}

	// 生成封面图片的 PUT 预签名 URL
	coverUploadURL, err := storage.GeneratePresignedURL(ctx, bucket, objectPrefix+".jpg", expires)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "生成封面上传凭证失败: " + err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status_code":      0,
		"status_msg":       "success",
		"video_upload_url": videoUploadURL, // 前端 PUT 视频文件到此 URL
		"cover_upload_url": coverUploadURL, // 前端 PUT 封面图片到此 URL
		"object_prefix":    objectPrefix,   // 前端发布时回传，后端用于拼接永久 URL
	})
}

// PublishAction 发布视频元数据（客户端 MinIO 直传完成后调用）。
// POST /douyin/publish/action/
//
// 安全设计：接收 object_prefix 而非完整 URL，后端自行拼接 play_url/cover_url，
// 防止客户端伪造任意外链作为视频地址。
func PublishAction(c *gin.Context) {
	actorID, _ := c.Get("user_id")
	authorID, _ := actorID.(int64)

	objectPrefix := c.PostForm("object_prefix")
	title := c.PostForm("title")

	if objectPrefix == "" || title == "" {
		c.JSON(http.StatusBadRequest, gin.H{"status_code": -1, "status_msg": "object_prefix and title are required"})
		return
	}

	// 后端自行拼接永久公开访问 URL，格式：http(s)://{endpoint}/{bucket}/{object}
	// 使用 config.Conf.MinIO 配置，确保域名来源可信，前端无法伪造。
	cfg := config.Conf.MinIO
	baseURL := fmt.Sprintf("http://%s/%s", cfg.Endpoint, cfg.BucketName)
	playURL := fmt.Sprintf("%s/%s.mp4", baseURL, objectPrefix)
	coverURL := fmt.Sprintf("%s/%s.jpg", baseURL, objectPrefix)

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()

	resp, err := rpc.VideoClient.PutVideo(ctx, &video.PutVideoRequest{
		AuthorId: authorID,
		PlayUrl:  playURL,
		CoverUrl: coverURL,
		Title:    title,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "RPC error: " + err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status_code": resp.StatusCode,
		"status_msg":  resp.StatusMsg,
		"video_id":    resp.VideoId,
	})
}

// PublishList 我的作品列表
func PublishList(c *gin.Context) {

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

	resp, err := rpc.VideoClient.GetPublishList(ctx, &video.GetPublishListRequest{
		UserId:  targetUserID,
		ActorId: actorIDInt64,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"status_code": -1, "status_msg": "RPC error: " + err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status_code": resp.StatusCode,
		"status_msg":  resp.StatusMsg,
		"video_list":  resp.VideoList,
	})
}
