package service

import (
	"context"
	"errors"

	"douyin-gin/app/user/internal/dal/db"
	"douyin-gin/app/user/internal/dal/model"
	"douyin-gin/pkg/jwt"
	"douyin-gin/pkg/snowflake"
	user "douyin-gin/idl/pb/user"

	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

// UserMicroservice 实现 user.UserServiceServer 接口。
// 通过 DI（零值结构体）注入，无需持有任何状态，所有依赖均通过包级单例访问。
type UserMicroservice struct {
	user.UnimplementedUserServiceServer // 前向兼容：未实现的方法返回 Unimplemented 错误
}

// ─────────────────────────────────────────────────────────────────
//  Register 用户注册
// ─────────────────────────────────────────────────────────────────

func (s *UserMicroservice) Register(ctx context.Context, req *user.RegisterRequest) (*user.RegisterResponse, error) {
	// 1. 参数基础校验
	if req.Username == "" || req.Password == "" {
		return nil, status.Error(codes.InvalidArgument, "username and password are required")
	}

	// 2. 检查用户名是否已占用
	_, err := db.GetUserByUsername(ctx, req.Username)
	if err == nil {
		// 查到记录，说明用户名已存在
		return &user.RegisterResponse{
			StatusCode: -1,
			StatusMsg:  "username already exists",
		}, nil
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		// 数据库意外错误
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	// 3. bcrypt 加密密码（cost=12，均衡安全与性能）
	hashedPwd, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to hash password: %v", err)
	}

	// 4. 雪花算法生成用户 ID
	userID := snowflake.NextID()

	// 5. 写入数据库
	newUser := &model.User{
		ID:       userID,
		Username: req.Username,
		Password: string(hashedPwd),
	}
	if err = db.CreateUser(ctx, newUser); err != nil {
		return nil, status.Errorf(codes.Internal, "failed to create user: %v", err)
	}

	// 6. 生成 JWT Token
	token, err := jwt.GenerateToken(userID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to generate token: %v", err)
	}

	return &user.RegisterResponse{
		StatusCode: 0,
		StatusMsg:  "success",
		UserId:     userID,
		Token:      token,
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  Login 用户登录
// ─────────────────────────────────────────────────────────────────

func (s *UserMicroservice) Login(ctx context.Context, req *user.LoginRequest) (*user.LoginResponse, error) {
	// 1. 参数校验
	if req.Username == "" || req.Password == "" {
		return nil, status.Error(codes.InvalidArgument, "username and password are required")
	}

	// 2. 根据用户名查库
	u, err := db.GetUserByUsername(ctx, req.Username)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return &user.LoginResponse{
				StatusCode: -1,
				StatusMsg:  "user not found",
			}, nil
		}
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	// 3. 校验密码（bcrypt 时间恒定比较，防时序攻击）
	if err = bcrypt.CompareHashAndPassword([]byte(u.Password), []byte(req.Password)); err != nil {
		return &user.LoginResponse{
			StatusCode: -1,
			StatusMsg:  "invalid password",
		}, nil
	}

	// 4. 生成 JWT Token
	token, err := jwt.GenerateToken(u.ID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to generate token: %v", err)
	}

	return &user.LoginResponse{
		StatusCode: 0,
		StatusMsg:  "success",
		UserId:     u.ID,
		Token:      token,
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  GetUserInfo 获取单个用户信息
// ─────────────────────────────────────────────────────────────────

func (s *UserMicroservice) GetUserInfo(ctx context.Context, req *user.GetUserInfoRequest) (*user.GetUserInfoResponse, error) {
	u, err := db.GetUserByID(ctx, req.UserId)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return &user.GetUserInfoResponse{
				StatusCode: -1,
				StatusMsg:  "user not found",
			}, nil
		}
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	return &user.GetUserInfoResponse{
		StatusCode: 0,
		StatusMsg:  "success",
		User:       modelToProto(u),
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  BatchGetUserInfo 批量获取用户信息（解决 N+1 瓶颈）
// ─────────────────────────────────────────────────────────────────

func (s *UserMicroservice) BatchGetUserInfo(ctx context.Context, req *user.BatchGetUserInfoRequest) (*user.BatchGetUserInfoResponse, error) {
	users, err := db.BatchGetUsers(ctx, req.UserIdList)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "db error: %v", err)
	}

	// 构建 id → model 的映射，保证返回顺序与入参一致
	userMap := make(map[int64]*model.User, len(users))
	for _, u := range users {
		userMap[u.ID] = u
	}

	pbUsers := make([]*user.User, 0, len(req.UserIdList))
	for _, id := range req.UserIdList {
		if u, ok := userMap[id]; ok {
			pbUsers = append(pbUsers, modelToProto(u))
		}
	}

	return &user.BatchGetUserInfoResponse{
		StatusCode: 0,
		StatusMsg:  "success",
		UserList:   pbUsers,
	}, nil
}

// ─────────────────────────────────────────────────────────────────
//  内部辅助：model.User → pb.User
// ─────────────────────────────────────────────────────────────────

// modelToProto 将数据库模型转换为 Protobuf 消息体。
// FollowCount / FollowerCount / TotalFavorited / WorkCount / FavoriteCount / IsFollow
// 等社交聚合字段暂时设为 0 / false，待 Relation 和 Interaction 服务就绪后由上层聚合填充。
func modelToProto(u *model.User) *user.User {
	return &user.User{
		Id:              u.ID,
		Name:            u.Username,
		Avatar:          u.Avatar,
		BackgroundImage: u.BackgroundImage,
		Signature:       u.Signature,
		// 社交数据暂由 Relation/Interaction 服务提供，此处占位
		FollowCount:    0,
		FollowerCount:  0,
		IsFollow:       false,
		TotalFavorited: 0,
		WorkCount:      0,
		FavoriteCount:  0,
	}
}
