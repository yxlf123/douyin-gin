package service

import (
	"context"

	agent "douyin-gin/idl/pb/agent"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AgentMicroservice 实现 agent.AgentServiceServer 接口。
type AgentMicroservice struct {
	agent.UnimplementedAgentServiceServer
}

// GetRecommendFeed 个性化推荐 Feed 入口。
// 调用推荐引擎（recommend.go）串联：召回 → 过滤 → 乱序，返回 video_id_list。
// 网关层收到 ID 列表后，再调用 Video 服务的 BatchGetVideoByIDs 拉取完整视频详情并聚合。
func (s *AgentMicroservice) GetRecommendFeed(ctx context.Context, req *agent.GetRecommendFeedRequest) (*agent.GetRecommendFeedResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}

	videoIDs, err := BuildRecommendFeed(ctx, req.UserId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "recommend engine error: %v", err)
	}

	return &agent.GetRecommendFeedResponse{
		StatusCode:  0,
		StatusMsg:   "success",
		VideoIdList: videoIDs,
	}, nil
}
