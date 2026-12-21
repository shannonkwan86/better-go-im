package syncclient

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	"go-im-v2/internal/service"
)

// PageFetcher 抽象增量拉取单页消息的能力，便于单测注入受控响应。
type PageFetcher interface {
	FetchPage(ctx context.Context, userID string, afterSeq int64, limit int) (service.SyncResponse, error)
}

// HTTPFetcher 调用服务端 GET /messages 游标补拉接口。
type HTTPFetcher struct {
	baseURL string
	client  *http.Client
}

// NewHTTPFetcher 创建基于 HTTP 的消息拉取器。
func NewHTTPFetcher(baseURL string, client *http.Client) *HTTPFetcher {
	if client == nil {
		client = http.DefaultClient
	}
	return &HTTPFetcher{baseURL: baseURL, client: client}
}

// FetchPage 按 afterSeq 分页拉取 userID 的已提交消息。
func (f *HTTPFetcher) FetchPage(ctx context.Context, userID string, afterSeq int64, limit int) (service.SyncResponse, error) {
	q := url.Values{}
	q.Set("user_id", userID)
	q.Set("after_seq", strconv.FormatInt(afterSeq, 10))
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	endpoint := f.baseURL + "/messages?" + q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return service.SyncResponse{}, err
	}
	resp, err := f.client.Do(req)
	if err != nil {
		return service.SyncResponse{}, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return service.SyncResponse{}, fmt.Errorf("sync http status=%d", resp.StatusCode)
	}
	var body service.SyncResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return service.SyncResponse{}, err
	}
	return body, nil
}
