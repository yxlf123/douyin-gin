package service

import (
	"context"

	"douyin-gin/app/relation/internal/dal/db"
	"douyin-gin/app/relation/internal/dal/model"
	"douyin-gin/pkg/snowflake"
	relation "douyin-gin/idl/pb/relation"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RelationMicroservice 实现 relation.RelationServiceServer 接口（同步架构）。
type RelationMicroservice struct {
	relation.UnimplementedRelationServiceServer
}

// ─────────────────────────────────────────────────────────────────
//  RelationAction — 关注 / 取消关注
// ─────────────────────────────────────────────────────────────────

func (s *RelationMicroservice) RelationAction(ctx context.Context, req *relation.RelationActionRequest) (*relation.RelationActionResponse, error) {
	if req.ActorId <= 0 || req.ToUserId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "actor_id and to_user_id are required")
	}
	if req.ActionType != 1 && req.ActionType != 2 {
		return nil, status.Error(codes.InvalidArgument, "action_type must be 1 (follow) or 2 (unfollow)")
	}
	if req.ActorId == req.ToUserId {
		return &relation.RelationActionResponse{StatusCode: -1, StatusMsg: "cannot follow yourself"}, nil
	}

	follow := &model.Follow{
		ID:        snowflake.NextID(),
		UserID:    req.ActorId,
		ToUserID:  req.ToUserId,
		IsDeleted: req.ActionType == 2, // 2-取关
	}

	if err := db.UpsertFollow(ctx, follow); err != nil {
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	return &relation.RelationActionResponse{StatusCode: 0, StatusMsg: "success"}, nil
}

// ─────────────────────────────────────────────────────────────────
//  GetFollowList — 关注列表（返回 ID 列表，Gateway 负责聚合用户详情）
// ─────────────────────────────────────────────────────────────────

func (s *RelationMicroservice) GetFollowList(ctx context.Context, req *relation.GetFollowListRequest) (*relation.GetFollowListResponse, error) {
	if req.UserId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}

	ids, err := db.GetFollowingUserIDs(ctx, req.UserId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	return &relation.GetFollowListResponse{
		StatusCode:  0,
		StatusMsg:   "success",
		UserIdList:  ids,
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  GetFollowerList — 粉丝列表
// ─────────────────────────────────────────────────────────────────

func (s *RelationMicroservice) GetFollowerList(ctx context.Context, req *relation.GetFollowerListRequest) (*relation.GetFollowerListResponse, error) {
	if req.UserId <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}

	ids, err := db.GetFollowerUserIDs(ctx, req.UserId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	return &relation.GetFollowerListResponse{
		StatusCode:  0,
		StatusMsg:   "success",
		UserIdList:  ids,
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  IsFollowing — 内部服务间调用：判断是否存在关注关系
// ─────────────────────────────────────────────────────────────────

func (s *RelationMicroservice) IsFollowing(ctx context.Context, req *relation.IsFollowingRequest) (*relation.IsFollowingResponse, error) {
	if req.ActorId <= 0 || req.TargetId <= 0 {
		return &relation.IsFollowingResponse{IsFollowing: false}, nil
	}

	ok, err := db.IsFollowing(ctx, req.ActorId, req.TargetId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	return &relation.IsFollowingResponse{IsFollowing: ok}, nil
}
