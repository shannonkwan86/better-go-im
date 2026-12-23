package main

import (
	"context"
	"fmt"
	"html/template"
	"net/http"
	"time"

	"go-im-v2/internal/route"
	"go-im-v2/internal/rpc"
)

var dashboard = template.Must(template.New("monitor").Parse(`<!doctype html>
<html lang="zh"><meta charset="utf-8"><meta http-equiv="refresh" content="5">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Go IM · 运行状态</title>
<style>body{background:#101922;color:#edf6ff;font:18px system-ui;max-width:760px;margin:8vh auto;padding:1em}
section{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:1em}
article{padding:1em;background:#1d2e3d;border-radius:12px}strong{display:block;font-size:2em;color:#71ebce}
p,a{color:#acc5dc}</style>
<h1>Go IM · 运行状态</h1><section>{{range .}}<article>{{.Label}}<strong>{{.Value}}</strong></article>{{end}}</section>
<p>每 5 秒刷新。在线数取自网关心跳，丢弃和失败为 Logic 本次启动以来的累计值。</p>
<a href="/metrics">Prometheus 指标</a></html>`))

type metric struct {
	Name, Kind, Label string
	Value             int64
}

func registerMonitor(mux *http.ServeMux, st route.Store, d *rpc.NotifyDispatcher) {
	handler := func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		nodes, err := st.ListNodes(ctx)
		if err != nil {
			http.Error(w, "gateway snapshot unavailable", http.StatusServiceUnavailable)
			return
		}
		var online int64
		for _, node := range nodes {
			online += int64(node.OnlineCount)
		}
		values := []metric{
			{"im_gateways", "gauge", "活跃网关", int64(len(nodes))},
			{"im_online_connections", "gauge", "在线连接", online},
			{"im_notify_dropped_total", "counter", "通知队列丢弃", d.DroppedCount()},
			{"im_notify_failed_total", "counter", "通知投递失败", d.FailedCount()},
		}
		if r.URL.Path == "/dashboard" {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			dashboard.Execute(w, values)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		for _, v := range values {
			fmt.Fprintf(w, "# TYPE %s %s\n%s %d\n", v.Name, v.Kind, v.Name, v.Value)
		}
	}
	mux.HandleFunc("GET /metrics", handler)
	mux.HandleFunc("GET /dashboard", handler)
}
