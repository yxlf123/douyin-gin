# ────────────────────────────────────────────────────────
# 第一阶段：编译环境 (Builder)
# 作用：拉取依赖，编译 Go 代码，生成二进制文件
# ────────────────────────────────────────────────────────
FROM golang:1.24-alpine AS builder

# 设置 Go 环境变量，使用国内代理加速下载，关闭 CGO 以确保纯静态编译
ENV GO111MODULE=on \
    GOPROXY=https://goproxy.cn,direct \
    CGO_ENABLED=0 \
    GOOS=linux \
    GOARCH=amd64

WORKDIR /build

# 先拷贝 mod 文件，利用 Docker 层缓存机制，只要依赖没变就不用重新下载
COPY go.mod go.sum ./
RUN go mod download

# 拷贝整个项目的代码
COPY . .

# 接收外部传入的构建参数（比如 app/gateway 或 app/interaction）
ARG SERVICE_PATH

# 进入指定的微服务目录进行编译，生成名为 main 的可执行文件
RUN cd ${SERVICE_PATH} && go build -o /build/main .


# ────────────────────────────────────────────────────────
# 第二阶段：运行环境 (Runner)
# 作用：丢弃庞大的 Go 源码和编译工具，只保留编译后的二进制文件
# ────────────────────────────────────────────────────────
FROM alpine:latest

# 设置时区为上海，这对时间戳校验、Feed流获取非常重要
RUN apk add --no-cache tzdata \
    && cp /usr/share/zoneinfo/Asia/Shanghai /etc/localtime \
    && echo "Asia/Shanghai" > /etc/timezone

WORKDIR /app

# 从 builder 阶段把编译好的二进制文件拷贝过来
COPY --from=builder /build/main /app/main

# 把配置文件拷贝过来（假设你的 config.yaml 放在项目根目录的 config 文件夹下）
# 这样微服务启动时才能读到配置
COPY --from=builder /build/config /app/config

# 暴露 PProf 的默认端口（仅仅是声明，实际映射由 docker-compose 控制）
EXPOSE 6060

# 启动微服务
CMD ["./main"]