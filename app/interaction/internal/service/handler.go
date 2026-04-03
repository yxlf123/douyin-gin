package service

import (
	"context"
	"fmt"

	"douyin-gin/app/interaction/internal/dal/db"
	"douyin-gin/app/interaction/internal/mq"
	interaction "douyin-gin/idl/pb/interaction"
	"douyin-gin/pkg/snowflake"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// InteractionMicroservice 实现 interaction.InteractionServiceServer 接口。
type InteractionMicroservice struct {
	interaction.UnimplementedInteractionServiceServer
}

// ─────────────────────────────────────────────────────────────────
//  FavoriteAction — 点赞 / 取消点赞（异步写）
// ─────────────────────────────────────────────────────────────────

// FavoriteAction 将点赞请求放入 MQ 队列后立即返回，由 Consumer 异步落库。
// 这样做的好处：gRPC 调用耗时极短（仅 MQ 网络 RTT），不会被 DB 写入阻塞。
func (s *InteractionMicroservice) FavoriteAction(ctx context.Context, req *interaction.FavoriteActionRequest) (*interaction.FavoriteActionResponse, error) {
	if req.UserId <= 0 || req.VideoId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id and video_id are required")
	}
	if req.ActionType != 1 && req.ActionType != 2 {
		return nil, status.Error(codes.InvalidArgument, "action_type must be 1 or 2")
	}

	msg := &mq.FavoriteMessage{
		FavoriteID: snowflake.NextID(), // 预生成 ID，Upsert 时使用
		UserID:     req.UserId,
		VideoID:    req.VideoId,
		ActionType: req.ActionType,
	}
	if err := mq.PublishFavoriteAction(msg); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to publish favorite action: %v", err)
	}

	return &interaction.FavoriteActionResponse{StatusCode: 0, StatusMsg: "success"}, nil
}

// ─────────────────────────────────────────────────────────────────
//  GetFavoriteList — 获取用户点赞视频的 ID 列表（同步读）
// ─────────────────────────────────────────────────────────────────

func (s *InteractionMicroservice) GetFavoriteList(ctx context.Context, req *interaction.GetFavoriteListRequest) (*interaction.GetFavoriteListResponse, error) {
	if req.UserId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}

	videoIDs, err := db.GetFavoriteVideoIDsByUserID(ctx, req.UserId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	return &interaction.GetFavoriteListResponse{
		StatusCode:  0,
		StatusMsg:   "success",
		VideoIdList: videoIDs,
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  CommentAction — 发布 / 删除评论（异步写）
// ─────────────────────────────────────────────────────────────────

// CommentAction 将评论操作推入 MQ。
// 发布评论时：在 Handler 侧预生成 CommentID，构造完整 Comment 对象后发消息。
// 注意：由于是异步写，调用方 Handler 返回的 Comment 对象中的 create_date 为
// 当前时间的近似值（毫秒级精度），实际落库时间可能略晚。
func (s *InteractionMicroservice) CommentAction(ctx context.Context, req *interaction.CommentActionRequest) (*interaction.CommentActionResponse, error) {
	if req.UserId <= 0 || req.VideoId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id and video_id are required")
	}

	msg := &mq.CommentMessage{
		UserID:      req.UserId,
		VideoID:     req.VideoId,
		ActionType:  req.ActionType,
		CommentText: req.CommentText,
		CommentID:   req.CommentId,
	}

	// 发布评论：预生成 CommentID，让 Consumer 落库时使用同一个 ID
	var returnComment *interaction.Comment
	if req.ActionType == 1 {
		commentID := snowflake.NextID()
		msg.CommentID = commentID
		// 立即构造返回对象（乐观返回，Consumer 稍后落库）
		returnComment = &interaction.Comment{
			Id:         commentID,
			UserId:     req.UserId,
			Content:    req.CommentText,
			CreateDate: fmt.Sprintf("乐观返回，ID=%d", commentID),
		}
	}

	if err := mq.PublishCommentAction(msg); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to publish comment action: %v", err)
	}

	return &interaction.CommentActionResponse{
		StatusCode: 0,
		StatusMsg:  "success",
		Comment:    returnComment,
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  GetCommentList — 获取视频评论列表（同步读）
// ─────────────────────────────────────────────────────────────────

func (s *InteractionMicroservice) GetCommentList(ctx context.Context, req *interaction.GetCommentListRequest) (*interaction.GetCommentListResponse, error) {
	if req.VideoId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "video_id is required")
	}

	comments, err := db.GetCommentsByVideoID(ctx, req.VideoId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	pbComments := make([]*interaction.Comment, 0, len(comments))
	for _, c := range comments {
		pbComments = append(pbComments, &interaction.Comment{
			Id:         c.ID,
			UserId:     c.UserID,
			Content:    c.Content,
			CreateDate: db.CommentToCreateDate(c.CreatedAt),
		})
	}

	return &interaction.GetCommentListResponse{
		StatusCode:  0,
		StatusMsg:   "success",
		CommentList: pbComments,
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  GetVideoFavoriteCount — 批量查询视频点赞数（内部接口，供 Video/Gateway 聚合）
// ─────────────────────────────────────────────────────────────────

func (s *InteractionMicroservice) GetVideoFavoriteCount(ctx context.Context, req *interaction.GetVideoFavoriteCountRequest) (*interaction.GetVideoFavoriteCountResponse, error) {
	infoMap, err := db.GetVideoFavoriteCounts(ctx, req.VideoIdList, req.ActorId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	items := make([]*interaction.VideoFavoriteInfo, 0, len(req.VideoIdList))
	for _, vid := range req.VideoIdList {
		item := &interaction.VideoFavoriteInfo{VideoId: vid}
		if info, ok := infoMap[vid]; ok {
			item.FavoriteCount = info.FavoriteCount
			item.IsFavorite = info.IsFavorite
		}
		items = append(items, item)
	}

	return &interaction.GetVideoFavoriteCountResponse{
		StatusCode: 0,
		StatusMsg:  "success",
		Items:      items,
	}, nil
}
