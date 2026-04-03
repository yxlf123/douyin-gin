// Package llm 封装通义千问（Qwen）大模型调用，兼容 OpenAI Chat API 格式。
// 核心功能：给定视频标题和封面 URL，让模型输出 3 个精准标签（JSON 数组格式）。
package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"douyin-gin/pkg/config"
)

// ─────────────────────────────────────────────────────────────────
//  OpenAI 兼容 API 数据结构
// ─────────────────────────────────────────────────────────────────

type chatMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"` // string 或 []contentPart（多模态）
}

type contentPart struct {
	Type     string    `json:"type"`
	Text     string    `json:"text,omitempty"`
	ImageURL *imageURL `json:"image_url,omitempty"`
}

type imageURL struct {
	URL string `json:"url"`
}

type chatRequest struct {
	Model    string        `json:"model"`
	Messages []chatMessage `json:"messages"`
	// 强制输出 JSON，防止模型输出 Markdown 代码块
	ResponseFormat *responseFormat `json:"response_format,omitempty"`
}

type responseFormat struct {
	Type string `json:"type"` // "json_object"
}

type chatResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

// ─────────────────────────────────────────────────────────────────
//  System Prompt
// ─────────────────────────────────────────────────────────────────

// systemPrompt 是严格约束模型输出格式的系统提示词。
// 核心要求：仅输出包含 3 个中文短标签的 JSON 数组，无任何多余内容。
const systemPrompt = `你是一个专业的短视频内容标签助手。
你的任务是根据给定的视频标题和封面图（如有），输出恰好 3 个精准的中文短标签。

【严格输出格式要求】
只输出一个 JSON 数组，不输出任何 Markdown 代码块（不要写 ` + "`" + `json` + "`" + `），不输出说明文字，不输出换行，直接输出原始 JSON。
示例：["萌宠", "日常", "搞笑"]

【标签规则】
- 每个标签 2-6 个汉字
- 标签应覆盖：内容类型、情感基调、受众群体三个维度
- 禁止标签中出现标点符号或空格`

// ─────────────────────────────────────────────────────────────────
//  GenerateTags 核心调用函数
// ─────────────────────────────────────────────────────────────────

// GenerateTags 调用通义千问 API，根据视频标题和封面 URL 生成 3 个推荐标签。
//
// 如果 coverURL 非空，使用多模态消息（vision）让模型同时理解封面图片内容；
// 如果 coverURL 为空，退化为纯文本标题分析。
//
// 返回值：标签 JSON 字符串（如 `["萌宠","日常","搞笑"]`），调用方自行存库。
func GenerateTags(ctx context.Context, title, coverURL string) (string, error) {
	cfg := config.Conf.LLM

	// 超时控制：LLM 调用最长等待 cfg.TimeoutSeconds，防止阻塞 MQ Consumer
	timeout := time.Duration(cfg.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 15 * time.Second // 默认 15 秒
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// 构造用户消息内容（支持多模态）
	userContent := buildUserContent(title, coverURL)

	reqBody := chatRequest{
		Model: cfg.ModelName,
		Messages: []chatMessage{
			{Role: "system", Content: systemPrompt},
			{Role: "user", Content: userContent},
		},
		// 强制 JSON 格式输出（部分模型支持此参数）
		ResponseFormat: &responseFormat{Type: "json_object"},
	}

	raw, err := doPost(ctx, cfg.BaseURL+"/chat/completions", cfg.APIKey, reqBody)
	if err != nil {
		return "", fmt.Errorf("llm.GenerateTags: http post failed: %w", err)
	}

	var resp chatResponse
	if err = json.Unmarshal(raw, &resp); err != nil {
		return "", fmt.Errorf("llm.GenerateTags: unmarshal response failed: %w", err)
	}
	if resp.Error != nil {
		return "", fmt.Errorf("llm.GenerateTags: API error: %s", resp.Error.Message)
	}
	if len(resp.Choices) == 0 || resp.Choices[0].Message.Content == "" {
		return "", fmt.Errorf("llm.GenerateTags: empty response from model")
	}

	content := strings.TrimSpace(resp.Choices[0].Message.Content)

	// 校验返回格式：必须是合法的 JSON 数组
	if err = validateTagsJSON(content); err != nil {
		return "", fmt.Errorf("llm.GenerateTags: invalid tags format %q: %w", content, err)
	}

	return content, nil
}

// buildUserContent 构造用户消息，有封面图时使用多模态格式。
func buildUserContent(title, coverURL string) any {
	if coverURL == "" {
		return fmt.Sprintf("视频标题：%s", title)
	}
	// 多模态：同时传入文本描述 + 图片 URL
	return []contentPart{
		{Type: "text", Text: fmt.Sprintf("视频标题：%s\n请结合封面图内容给出标签。", title)},
		{Type: "image_url", ImageURL: &imageURL{URL: coverURL}},
	}
}

// doPost 执行 HTTP POST 请求，返回响应 body。
func doPost(ctx context.Context, url, apiKey string, body any) ([]byte, error) {
	data, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	return io.ReadAll(resp.Body)
}

// validateTagsJSON 校验模型输出必须是包含 3 个字符串的 JSON 数组。
func validateTagsJSON(s string) error {
	var tags []string
	if err := json.Unmarshal([]byte(s), &tags); err != nil {
		return fmt.Errorf("不是合法 JSON 数组: %w", err)
	}
	if len(tags) != 3 {
		return fmt.Errorf("期望 3 个标签，实际 %d 个", len(tags))
	}
	return nil
}
