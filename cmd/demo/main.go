// Command demo verifies the local two-gateway stack and measures successful round trips.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"go-im-v2/internal/protocol"
	"go-im-v2/internal/service"
)

const base = "http://127.0.0.1:18080"

var client = http.Client{Timeout: 5 * time.Second}

func main() {
	workers := flag.Int("c", 1, "parallel sender/receiver pairs")
	count := flag.Int("n", 1, "messages per pair")
	flag.Parse()
	if *workers < 1 || *count < 1 {
		log.Fatal("c and n must be positive")
	}
	var node service.DispatchResponse
	check(get("/dispatch", &node))
	if !(node.NodeID == "gw-1" && node.WSAddr == "127.0.0.1:18081" || node.NodeID == "gw-2" && node.WSAddr == "127.0.0.1:18082") {
		log.Fatalf("unexpected dispatch: %+v", node)
	}
	fmt.Printf("dispatch=%s %s\n", node.NodeID, node.WSAddr)
	run(*workers, *count)
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func get(path string, out any) error {
	resp, err := client.Get(base + path)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s: %s", path, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func connect(port int, user string) (*websocket.Conn, error) {
	url := fmt.Sprintf("ws://127.0.0.1:%d/ws?user_id=%s", port, user)
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	c, _, err := dialer.Dial(url, nil)
	return c, err
}

func expect(c *websocket.Conn, kind string, seq int64, id string) error {
	if err := c.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	var p protocol.Packet
	if err := c.ReadJSON(&p); err != nil {
		return err
	}
	var latest int64
	if kind == "notify" {
		latest, seq = seq, 0
	}
	if p.Type != kind || p.Seq != seq || p.LatestSeq != latest || p.MsgID != id || p.Content != "" {
		return fmt.Errorf("want %s %d %q, got %+v", kind, seq, id, p)
	}
	return nil
}

func send(c *websocket.Conn, p protocol.Packet, seq int64) error {
	if err := c.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	if err := c.WriteJSON(p); err != nil {
		return err
	}
	return expect(c, "ack", seq, p.MsgID)
}

func pair(key string, times []time.Duration) error {
	from, to := "a"+key, "b"+key
	a, err := connect(18081, from)
	if err != nil {
		return err
	}
	defer a.Close()
	b, err := connect(18082, to)
	if err != nil {
		return err
	}
	defer b.Close()
	var p protocol.Packet
	for i := range times {
		seq := int64(i + 1)
		p = protocol.Packet{Type: "chat", MsgID: fmt.Sprint(seq), To: to, Content: "hello " + key}
		start := time.Now()
		if err := send(a, p, seq); err != nil {
			return err
		}
		if err := expect(b, "notify", seq, ""); err != nil {
			return err
		}
		times[i] = time.Since(start)
	}
	last := int64(len(times))
	if err := send(a, p, last); err != nil {
		return err
	}
	if err := pull(from, p, last); err != nil {
		return err
	}
	replacement, err := connect(18081, to)
	if err != nil {
		return err
	}
	defer replacement.Close()
	return expect(b, "kicked", 0, "")
}

func pull(from string, p protocol.Packet, last int64) error {
	var page service.SyncResponse
	path := fmt.Sprintf("/messages?user_id=%s&after_seq=%d", p.To, last-1)
	if err := get(path, &page); err != nil {
		return err
	}
	if len(page.Messages) != 1 || page.NextSeq != last || page.HasMore {
		return fmt.Errorf("unexpected page %+v", page)
	}
	m := page.Messages[0]
	if m.Seq != last || m.From != from || m.To != p.To || m.MsgID != p.MsgID || m.Content != p.Content {
		return fmt.Errorf("unexpected message %+v", m)
	}
	return nil
}

func run(workers, count int) {
	start := time.Now()
	samples := make([]time.Duration, workers*count)
	failures := make(chan error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			key := fmt.Sprintf("%d-%d", start.UnixNano(), i)
			if err := pair(key, samples[i*count:(i+1)*count]); err != nil {
				failures <- fmt.Errorf("pair %d: %w", i, err)
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(failures)
	if len(failures) > 0 {
		log.Fatalf("%d/%d pairs failed; first: %v", len(failures), workers, <-failures)
	}
	slices.Sort(samples)
	n := len(samples)
	fmt.Printf("PASS chat/ack/notify/retry/pull/kick pairs=%d messages=%d elapsed=%s msg/s=%.1f p50=%s p95=%s p99=%s\n", workers, n, elapsed, float64(n)/elapsed.Seconds(), samples[(n-1)/2], samples[(95*n-1)/100], samples[(99*n-1)/100])
}
