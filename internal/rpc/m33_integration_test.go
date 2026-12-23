package rpc_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"go-im-v2/internal/gateway"
	imv1 "go-im-v2/internal/pb/imv1"
	"go-im-v2/internal/protocol"
	"go-im-v2/internal/rpc"
	"go-im-v2/internal/service"
	"go-im-v2/internal/store"
)

const defaultTestDSN = "root:root@tcp(127.0.0.1:3308)/go_im_v2_test?parseTime=true&loc=Local"

// slowSaveStore 用于在真实 MySQL 前注入可控延迟，模拟 Gateway 超时但 Logic 最终提交的场景。
type slowSaveStore struct {
	inner store.MessageStore
	delay atomic.Int64 // nanoseconds
	calls atomic.Int64
}

func (s *slowSaveStore) SaveMessage(ctx context.Context, msg store.Message) (store.SavedMessage, bool, error) {
	s.calls.Add(1)
	if d := time.Duration(s.delay.Load()); d > 0 {
		time.Sleep(d)
	}
	return s.inner.SaveMessage(ctx, msg)
}

func (s *slowSaveStore) ListOfflineMessages(ctx context.Context, userID string, afterSeq int64, limit int) ([]store.Message, error) {
	return s.inner.ListOfflineMessages(ctx, userID, afterSeq, limit)
}

// countingLogicClient 统计 Gateway 调用 LogicService.SendMessage 的次数，断言绝不自动重试。
type countingLogicClient struct {
	inner imv1.LogicServiceClient
	calls atomic.Int64
}

func (c *countingLogicClient) SendMessage(ctx context.Context, in *imv1.SendMessageRequest, opts ...grpc.CallOption) (*imv1.SendMessageResponse, error) {
	c.calls.Add(1)
	return c.inner.SendMessage(ctx, in, opts...)
}

type m33Cluster struct {
	store       *slowSaveStore
	logicClient *countingLogicClient
	dispatcher  *rpc.NotifyDispatcher
	gwHub       *gateway.Hub
	gwWSURL     string
	logicHTTP   string
	gwGRPCAddr  string
	cleanup     func()
}

func startM33Cluster(t *testing.T, sendTimeout time.Duration, breakGatewayPush bool) *m33Cluster {
	t.Helper()

	dsn := os.Getenv("IM_TEST_MYSQL_DSN")
	if dsn == "" {
		dsn = defaultTestDSN
	}
	initCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	rawStore, err := store.NewMySQLStore(initCtx, dsn)
	cancel()
	if err != nil {
		t.Skipf("mysql unavailable for M3.3 integration test (%v)", err)
	}
	wrappedStore := &slowSaveStore{inner: rawStore}

	// 1. 启动 Gateway gRPC Push 服务
	gwHub := gateway.NewHub()
	gwLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen gw grpc: %v", err)
	}
	gwGRPCSrv := grpc.NewServer()
	imv1.RegisterGatewayPushServiceServer(gwGRPCSrv, rpc.NewGatewayPushServer(gwHub))
	go func() { _ = gwGRPCSrv.Serve(gwLis) }()

	gwGRPCAddr := gwLis.Addr().String()
	if breakGatewayPush {
		gwGRPCSrv.Stop()
		_ = gwLis.Close()
	}

	// 2. 启动 Logic（gRPC + HTTP + 异步 NotifyDispatcher）
	gwConn, err := grpc.NewClient(gwGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial gw grpc: %v", err)
	}
	dispatcher := rpc.NewNotifyDispatcher(imv1.NewGatewayPushServiceClient(gwConn), 64, 4, 300*time.Millisecond)
	chatSvc := service.NewChatService(dispatcher, wrappedStore)

	logicLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen logic grpc: %v", err)
	}
	logicGRPCSrv := grpc.NewServer()
	imv1.RegisterLogicServiceServer(logicGRPCSrv, rpc.NewLogicServer(chatSvc))
	go func() { _ = logicGRPCSrv.Serve(logicLis) }()

	logicHTTPSrv := httptest.NewServer(service.NewSyncHandler(wrappedStore))

	// 3. 启动 Gateway WS 服务（连向 Logic gRPC）
	logicConn, err := grpc.NewClient(logicLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial logic grpc: %v", err)
	}
	countedClient := &countingLogicClient{inner: imv1.NewLogicServiceClient(logicConn)}
	gwHandler := rpc.NewGatewayHandler(gwHub, countedClient, sendTimeout)
	gwHTTPSrv := httptest.NewServer(gateway.NewWSHandler(gwHub, gwHandler))

	cleanup := func() {
		gwHTTPSrv.Close()
		gwHub.CloseAll()
		gwGRPCSrv.GracefulStop()
		_ = logicConn.Close()
		logicHTTPSrv.Close()
		logicGRPCSrv.GracefulStop()
		drainCtx, drainCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = dispatcher.Close(drainCtx)
		drainCancel()
		_ = gwConn.Close()
		_ = rawStore.Close()
	}
	t.Cleanup(cleanup)

	return &m33Cluster{
		store:       wrappedStore,
		logicClient: countedClient,
		dispatcher:  dispatcher,
		gwHub:       gwHub,
		gwWSURL:     "ws" + strings.TrimPrefix(gwHTTPSrv.URL, "http"),
		logicHTTP:   logicHTTPSrv.URL,
		gwGRPCAddr:  gwGRPCAddr,
		cleanup:     cleanup,
	}
}

func dialWS(t *testing.T, baseURL, userID string) *websocket.Conn {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial(baseURL+"?user_id="+userID, nil)
	if err != nil {
		t.Fatalf("dial ws %s: %v", userID, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func readPkt(t *testing.T, conn *websocket.Conn, timeout time.Duration) protocol.Packet {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	var pkt protocol.Packet
	if err := conn.ReadJSON(&pkt); err != nil {
		t.Fatalf("read ws packet: %v", err)
	}
	return pkt
}

func fetchMessages(t *testing.T, baseURL, userID string, afterSeq int64) service.SyncResponse {
	t.Helper()
	resp, err := http.Get(fmt.Sprintf("%s?user_id=%s&after_seq=%d&limit=50", baseURL, userID, afterSeq))
	if err != nil {
		t.Fatalf("http get /messages: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("http status=%d, want 200", resp.StatusCode)
	}
	var out service.SyncResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode sync response: %v", err)
	}
	return out
}

func TestM33_E2E_CrossProcessChat_AckNotifyAndHTTPPullSameSeq(t *testing.T) {
	c := startM33Cluster(t, 3*time.Second, false)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "m33-alice-"+suffix, "m33-bob-"+suffix
	msgID := "m33-msg-" + suffix

	alice := dialWS(t, c.gwWSURL, aliceID)
	bob := dialWS(t, c.gwWSURL, bobID)

	if err := alice.WriteJSON(protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   msgID,
		To:      bobID,
		Content: "hello-grpc-m33",
	}); err != nil {
		t.Fatalf("alice send: %v", err)
	}

	ack := readPkt(t, alice, 3*time.Second)
	if ack.Type != protocol.TypeAck || ack.MsgID != msgID || ack.Seq <= 0 {
		t.Fatalf("unexpected ack: %+v", ack)
	}

	notify := readPkt(t, bob, 3*time.Second)
	if notify.Type != protocol.TypeNotify || notify.LatestSeq != ack.Seq || notify.Content != "" {
		t.Fatalf("unexpected notify: %+v (want latest_seq=%d and empty body)", notify, ack.Seq)
	}

	pulled := fetchMessages(t, c.logicHTTP, bobID, 0)
	if len(pulled.Messages) != 1 || pulled.Messages[0].Seq != ack.Seq || pulled.Messages[0].Content != "hello-grpc-m33" {
		t.Fatalf("unexpected pulled messages: %+v", pulled)
	}
}

func TestM33_E2E_GatewayToLogicTimeout_ResultUnknownNoAutoRetryAndClientResend(t *testing.T) {
	// Gateway 超时 60ms，Logic 慢写 180ms（超时但事务最终会提交）
	c := startM33Cluster(t, 60*time.Millisecond, false)
	c.store.delay.Store(int64(180 * time.Millisecond))

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "m33-to-alice-"+suffix, "m33-to-bob-"+suffix
	msgID := "m33-to-msg-" + suffix

	alice := dialWS(t, c.gwWSURL, aliceID)
	bob := dialWS(t, c.gwWSURL, bobID)

	if err := alice.WriteJSON(protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   msgID,
		To:      bobID,
		Content: "slow-commit-payload",
	}); err != nil {
		t.Fatalf("alice send: %v", err)
	}

	// Gateway 必须返回 result_unknown，且绝不自动重试
	firstResp := readPkt(t, alice, 2*time.Second)
	if firstResp.Type != protocol.TypeError || firstResp.MsgID != msgID || firstResp.Error != "result_unknown" {
		t.Fatalf("got %+v, want result_unknown", firstResp)
	}
	if calls := c.logicClient.calls.Load(); calls != 1 {
		t.Fatalf("logic SendMessage calls=%d, want strictly 1 (no auto retry)", calls)
	}

	// 等待慢写提交完成并观察 Bob 收到首次 notify
	firstNotify := readPkt(t, bob, 2*time.Second)
	if firstNotify.Type != protocol.TypeNotify || firstNotify.LatestSeq <= 0 {
		t.Fatalf("unexpected first notify: %+v", firstNotify)
	}

	// 恢复正常写速度，客户端携带相同 msg_id 与完整原始内容重发
	c.store.delay.Store(0)
	if err := alice.WriteJSON(protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   msgID,
		To:      bobID,
		Content: "slow-commit-payload",
	}); err != nil {
		t.Fatalf("alice resend: %v", err)
	}

	ack := readPkt(t, alice, 2*time.Second)
	if ack.Type != protocol.TypeAck || ack.MsgID != msgID || ack.Seq != firstNotify.LatestSeq {
		t.Fatalf("resend ack=%+v, want ack with original seq=%d", ack, firstNotify.LatestSeq)
	}

	// 数据库中严格只有 1 条记录
	pulled := fetchMessages(t, c.logicHTTP, bobID, 0)
	if len(pulled.Messages) != 1 || pulled.Messages[0].Seq != ack.Seq {
		t.Fatalf("expected strictly 1 persisted message, got %+v", pulled.Messages)
	}
}

func TestM33_E2E_DuplicateMsgID_ContentConflictDoesNotOverwrite(t *testing.T) {
	c := startM33Cluster(t, 3*time.Second, false)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "m33-cf-alice-"+suffix, "m33-cf-bob-"+suffix
	msgID := "m33-cf-msg-" + suffix

	alice := dialWS(t, c.gwWSURL, aliceID)

	if err := alice.WriteJSON(protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   msgID,
		To:      bobID,
		Content: "original-body",
	}); err != nil {
		t.Fatalf("first send: %v", err)
	}
	ack := readPkt(t, alice, 2*time.Second)
	if ack.Type != protocol.TypeAck {
		t.Fatalf("first send got %+v, want ack", ack)
	}

	// 复用 msg_id 但篡改内容
	if err := alice.WriteJSON(protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   msgID,
		To:      bobID,
		Content: "tampered-body",
	}); err != nil {
		t.Fatalf("conflict send: %v", err)
	}
	conflict := readPkt(t, alice, 2*time.Second)
	if conflict.Type != protocol.TypeError || conflict.MsgID != msgID || conflict.Error != "msg_id_conflict" {
		t.Fatalf("got %+v, want msg_id_conflict", conflict)
	}

	pulled := fetchMessages(t, c.logicHTTP, bobID, 0)
	if len(pulled.Messages) != 1 || pulled.Messages[0].Content != "original-body" {
		t.Fatalf("original message overwritten or duplicated: %+v", pulled.Messages)
	}
}

func TestM33_E2E_ConcurrentSameMsgID_SingleflightAndSingleNotify(t *testing.T) {
	c := startM33Cluster(t, 3*time.Second, false)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "m33-sf-alice-"+suffix, "m33-sf-bob-"+suffix
	msgID := "m33-sf-msg-" + suffix

	bob := dialWS(t, c.gwWSURL, bobID)

	const workers = 20
	seqs := make([]int64, workers)
	errs := make([]error, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			resp, err := c.logicClient.SendMessage(context.Background(), &imv1.SendMessageRequest{
				FromUser: aliceID,
				MsgId:    msgID,
				ToUser:   bobID,
				Content:  "concurrent-body",
			})
			errs[idx] = err
			if resp != nil {
				seqs[idx] = resp.GetSeq()
			}
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d err=%v", i, errs[i])
		}
		if seqs[i] <= 0 || seqs[i] != seqs[0] {
			t.Fatalf("worker %d seq=%d, want %d", i, seqs[i], seqs[0])
		}
	}

	notify := readPkt(t, bob, 2*time.Second)
	if notify.Type != protocol.TypeNotify || notify.LatestSeq != seqs[0] {
		t.Fatalf("unexpected notify: %+v", notify)
	}

	// 短窗口内不应收到第二条重复 notify
	_ = bob.SetReadDeadline(time.Now().Add(150 * time.Millisecond))
	var extra protocol.Packet
	if err := bob.ReadJSON(&extra); err == nil {
		t.Fatalf("unexpected duplicate notify: %+v", extra)
	}
}

func TestM33_E2E_LogicToGatewayNotifyFailure_DoesNotRollbackAndPullCatchesUp(t *testing.T) {
	// 故意让 Gateway 的 gRPC Push 端口不可达
	c := startM33Cluster(t, 3*time.Second, true)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	aliceID, bobID := "m33-nf-alice-"+suffix, "m33-nf-bob-"+suffix
	msgID := "m33-nf-msg-" + suffix

	alice := dialWS(t, c.gwWSURL, aliceID)
	if err := alice.WriteJSON(protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   msgID,
		To:      bobID,
		Content: "push-failed-still-persisted",
	}); err != nil {
		t.Fatalf("alice send: %v", err)
	}

	ack := readPkt(t, alice, 2*time.Second)
	if ack.Type != protocol.TypeAck || ack.MsgID != msgID || ack.Seq <= 0 {
		t.Fatalf("expected ack even when PushNotify fails, got %+v", ack)
	}

	// Bob 靠 HTTP 拉取补齐消息
	pulled := fetchMessages(t, c.logicHTTP, bobID, 0)
	if len(pulled.Messages) != 1 || pulled.Messages[0].Seq != ack.Seq || pulled.Messages[0].Content != "push-failed-still-persisted" {
		t.Fatalf("expected persisted message via pull, got %+v", pulled.Messages)
	}
}

func TestM33_E2E_ExplicitBusinessErrors_NotResultUnknown(t *testing.T) {
	c := startM33Cluster(t, 3*time.Second, false)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	alice := dialWS(t, c.gwWSURL, "m33-err-alice-"+suffix)

	cases := []struct {
		name      string
		pkt       protocol.Packet
		wantError string
	}{
		{
			name:      "missing_msg_id",
			pkt:       protocol.Packet{Type: protocol.TypeChat, To: "bob", Content: "hi"},
			wantError: "missing_msg_id",
		},
		{
			name:      "missing_to",
			pkt:       protocol.Packet{Type: protocol.TypeChat, MsgID: "m-err-1", Content: "hi"},
			wantError: "missing_to",
		},
		{
			name:      "unsupported_packet_type",
			pkt:       protocol.Packet{Type: "unknown_type", MsgID: "m-err-2"},
			wantError: "unsupported_packet_type",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := alice.WriteJSON(tc.pkt); err != nil {
				t.Fatalf("write: %v", err)
			}
			got := readPkt(t, alice, 2*time.Second)
			if got.Type != protocol.TypeError || got.Error != tc.wantError {
				t.Fatalf("got %+v, want error=%q", got, tc.wantError)
			}
		})
	}
}
