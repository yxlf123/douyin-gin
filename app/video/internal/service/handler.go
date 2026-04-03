package service

import (
	"context"
	"log"
	"time"

	"douyin-gin/app/video/internal/dal/db"
	"douyin-gin/app/video/internal/dal/model"
	"douyin-gin/app/video/internal/mq"
	"douyin-gin/pkg/snowflake"
	video "douyin-gin/idl/pb/video"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// VideoMicroservice 实现 video.VideoServiceServer 接口。
type VideoMicroservice struct {
	video.UnimplementedVideoServiceServer
}

// ─────────────────────────────────────────────────────────────────
//  PutVideo — 发布视频（存储元数据）
// ─────────────────────────────────────────────────────────────────

func (s *VideoMicroservice) PutVideo(ctx context.Context, req *video.PutVideoRequest) (*video.PutVideoResponse, error) {
	if req.AuthorId <= 0 || req.PlayUrl == "" || req.Title == "" {
		return nil, status.Error(codes.InvalidArgument, "author_id, play_url and title are required")
	}

	videoID := snowflake.NextID()

	v := &model.Video{
		ID:       videoID,
		AuthorID: req.AuthorId,
		PlayURL:  req.PlayUrl,
		CoverURL: req.CoverUrl,
		Title:    req.Title,
	}
	if err := db.CreateVideo(ctx, v); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to create video: %v", err)
	}

	// 落库成功后，异步发送 MQ 消息通知 Agent 服务进行 AI 打标签。
	// 使用 goroutine 异步发送：即便 MQ 暂时不可用也不阻塞当前请求，失败仅打印日志。
	go func() {
		if err := mq.PublishVideoPublish(&mq.VideoPublishMessage{
			VideoID:  videoID,
			AuthorID: req.AuthorId,
			Title:    req.Title,
			CoverURL: req.CoverUrl,
		}); err != nil {
			log.Printf("[video/service] MQ 发送失败，vid=%d err=%v（标签将缺失，可重试）", videoID, err)
		}
	}()

	return &video.PutVideoResponse{
		StatusCode: 0,
		StatusMsg:  "success",
		VideoId:    videoID,
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  Feed — 视频流（时间线翻页）
// ─────────────────────────────────────────────────────────────────

func (s *VideoMicroservice) Feed(ctx context.Context, req *video.FeedRequest) (*video.FeedResponse, error) {
	// latest_time 为 0 时表示首次请求，取当前时间
	var latestTime time.Time
	if req.LatestTime == 0 {
		latestTime = time.Now()
	} else {
		// 客户端传毫秒时间戳
		latestTime = time.UnixMilli(req.LatestTime)
	}

	videos, err := db.GetVideosByLatestTime(ctx, latestTime, 30)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	pbVideos := make([]*video.Video, 0, len(videos))
	for _, v := range videos {
		pbVideos = append(pbVideos, modelToProto(v, req.ActorId))
	}

	// next_time：本批最老（最后一条）视频的创建时间戳（毫秒）
	var nextTime int64
	if len(videos) > 0 {
		nextTime = videos[len(videos)-1].CreatedAt.UnixMilli()
	}

	return &video.FeedResponse{
		StatusCode: 0,
		StatusMsg:  "success",
		VideoList:  pbVideos,
		NextTime:   nextTime,
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  GetPublishList — 发布列表
// ─────────────────────────────────────────────────────────────────

func (s *VideoMicroservice) GetPublishList(ctx context.Context, req *video.GetPublishListRequest) (*video.GetPublishListResponse, error) {
	if req.UserId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}

	videos, err := db.GetVideosByAuthorID(ctx, req.UserId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	pbVideos := make([]*video.Video, 0, len(videos))
	for _, v := range videos {
		pbVideos = append(pbVideos, modelToProto(v, req.ActorId))
	}

	return &video.GetPublishListResponse{
		StatusCode: 0,
		StatusMsg:  "success",
		VideoList:  pbVideos,
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  BatchGetVideoByIDs — 批量查询（供 Gateway 聚合互动 / 收藏列表）
// ─────────────────────────────────────────────────────────────────

func (s *VideoMicroservice) BatchGetVideoByIDs(ctx context.Context, req *video.BatchGetVideoByIDsRequest) (*video.BatchGetVideoByIDsResponse, error) {
	videos, err := db.BatchGetVideosByIDs(ctx, req.VideoIdList)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	// 构建 id → model 的映射，保证返回顺序与入参一致
	videoMap := make(map[int64]*model.Video, len(videos))
	for _, v := range videos {
		videoMap[v.ID] = v
	}

	pbVideos := make([]*video.Video, 0, len(req.VideoIdList))
	for _, id := range req.VideoIdList {
		if v, ok := videoMap[id]; ok {
			pbVideos = append(pbVideos, modelToProto(v, req.ActorId))
		}
	}

	return &video.BatchGetVideoByIDsResponse{
		StatusCode: 0,
		StatusMsg:  "success",
		VideoList:  pbVideos,
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  内部辅助：model.Video → pb.Video
// ─────────────────────────────────────────────────────────────────

// modelToProto 将数据库模型转换为 Protobuf 消息体。
// FavoriteCount / CommentCount / IsFavorite 等互动字段暂填 0 / false，
// 第三阶段 Interaction 服务就绪后由 Gateway 聚合 GetVideoFavoriteCount 接口填充。
func modelToProto(v *model.Video, _ int64) *video.Video {
	return &video.Video{
		Id:            v.ID,
		AuthorId:      v.AuthorID,
		PlayUrl:       v.PlayURL,
		CoverUrl:      v.CoverURL,
		Title:         v.Title,
		FavoriteCount: 0,     // 待 Interaction 服务阶段填充
		CommentCount:  0,     // 待 Interaction 服务阶段填充
		IsFavorite:    false, // 待 Interaction 服务阶段填充
	}
}
