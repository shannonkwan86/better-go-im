package service

import (
	"encoding/json"
	"math/rand/v2"
	"net/http"

	"go-im-v2/internal/route"
)

// DispatchResponse 是 GET /dispatch 接入调度接口的 JSON 响应结构。
type DispatchResponse struct {
	NodeID string `json:"node_id"`
	WSAddr string `json:"ws_addr"`
}

// NewDispatchHandler 返回长连接接入调度接口：GET /dispatch。
// 使用 Power of Two Choices（随机二选一，选 online_count 更低的节点），防负载倾斜与羊群效应。
func NewDispatchHandler(st route.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if st == nil {
			http.Error(w, "dispatch unavailable", http.StatusServiceUnavailable)
			return
		}

		nodes, err := st.ListNodes(r.Context())
		if err != nil || len(nodes) == 0 {
			http.Error(w, "no active gateway available", http.StatusServiceUnavailable)
			return
		}

		chosen := pickGatewayPowerOfTwo(nodes)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(DispatchResponse{
			NodeID: chosen.NodeID,
			WSAddr: chosen.WSAddr,
		})
	}
}

func pickGatewayPowerOfTwo(nodes []route.NodeInfo) route.NodeInfo {
	if len(nodes) == 1 {
		return nodes[0]
	}
	i := rand.IntN(len(nodes))
	j := rand.IntN(len(nodes) - 1)
	if j >= i {
		j++
	}
	a, b := nodes[i], nodes[j]
	if a.OnlineCount < b.OnlineCount {
		return a
	}
	if b.OnlineCount < a.OnlineCount {
		return b
	}
	if rand.IntN(2) == 0 {
		return a
	}
	return b
}
