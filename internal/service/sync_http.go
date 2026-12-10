package service

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"go-im-v2/internal/store"
)

const (
	defaultSyncLimit = 50
	maxSyncLimit     = 100
)

// SyncResponse 是 GET /messages 离线游标补拉接口的 JSON 响应结构。
type SyncResponse struct {
	Messages []store.Message `json:"messages"`
	NextSeq  int64           `json:"next_seq"`
	HasMore  bool            `json:"has_more"`
}

// NewSyncHandler 返回离线游标补拉接口：GET /messages?user_id=...&after_seq=0&limit=50。
func NewSyncHandler(st store.MessageStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		userID := strings.TrimSpace(r.URL.Query().Get("user_id"))
		if userID == "" {
			http.Error(w, "missing user_id", http.StatusBadRequest)
			return
		}

		var afterSeq int64
		if raw := r.URL.Query().Get("after_seq"); raw != "" {
			v, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || v < 0 {
				http.Error(w, "invalid after_seq", http.StatusBadRequest)
				return
			}
			afterSeq = v
		}

		limit := defaultSyncLimit
		if raw := r.URL.Query().Get("limit"); raw != "" {
			v, err := strconv.Atoi(raw)
			if err != nil {
				http.Error(w, "invalid limit", http.StatusBadRequest)
				return
			}
			if v > 0 {
				limit = min(v, maxSyncLimit)
			}
		}

		msgs, err := st.ListOfflineMessages(r.Context(), userID, afterSeq, limit+1)
		if err != nil {
			http.Error(w, "query failed", http.StatusInternalServerError)
			return
		}

		hasMore := len(msgs) > limit
		if hasMore {
			msgs = msgs[:limit]
		}
		nextSeq := afterSeq
		if len(msgs) > 0 {
			nextSeq = msgs[len(msgs)-1].Seq
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(SyncResponse{Messages: msgs, NextSeq: nextSeq, HasMore: hasMore})
	}
}
