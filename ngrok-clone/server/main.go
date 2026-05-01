package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ─── Types ────────────────────────────────────────────────────────────────────

type Tunnel struct {
	ID         string    `json:"id"`
	PublicURL  string    `json:"public_url"`
	PublicPort int       `json:"public_port"`
	LocalAddr  string    `json:"local_addr"`
	Proto      string    `json:"proto"`
	CreatedAt  time.Time `json:"created_at"`
	Requests   int64     `json:"requests"`
	BytesIn    int64     `json:"bytes_in"`
	BytesOut   int64     `json:"bytes_out"`
	Status     string    `json:"status"`
}

type RequestLog struct {
	ID         string            `json:"id"`
	TunnelID   string            `json:"tunnel_id"`
	Method     string            `json:"method"`
	Path       string            `json:"path"`
	StatusCode int               `json:"status_code"`
	Duration   int64             `json:"duration_ms"`
	BytesIn    int64             `json:"bytes_in"`
	BytesOut   int64             `json:"bytes_out"`
	RemoteAddr string            `json:"remote_addr"`
	Headers    map[string]string `json:"headers"`
	Timestamp  time.Time         `json:"timestamp"`
}

// ─── Server ───────────────────────────────────────────────────────────────────

type Server struct {
	mu         sync.RWMutex
	tunnels    map[string]*Tunnel      // id → tunnel
	reqLogs    map[string][]RequestLog // id → logs
	listeners  map[string]net.Listener // id → listener
	sseClients []chan string
	hostIP     string
	dashPort   int
	nextPort   int32 // atomic counter for port allocation
}

func NewServer(hostIP string, dashPort int, startPort int) *Server {
	return &Server{
		tunnels:   make(map[string]*Tunnel),
		reqLogs:   make(map[string][]RequestLog),
		listeners: make(map[string]net.Listener),
		hostIP:    hostIP,
		dashPort:  dashPort,
		nextPort:  int32(startPort),
	}
}

// ─── Port allocation ──────────────────────────────────────────────────────────

func (s *Server) allocPort() (int, net.Listener, error) {
	// Try up to 50 ports starting from nextPort
	for i := 0; i < 50; i++ {
		port := int(atomic.AddInt32(&s.nextPort, 1))
		ln, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", port))
		if err == nil {
			return port, ln, nil
		}
	}
	return 0, nil, fmt.Errorf("no available ports")
}

// ─── Tunnel lifecycle ─────────────────────────────────────────────────────────

func (s *Server) createTunnel(localAddr, proto string) (*Tunnel, error) {
	id := generateID(8)

	// Allocate a port and start listening
	port, ln, err := s.allocPort()
	if err != nil {
		return nil, err
	}

	publicURL := fmt.Sprintf("http://%s:%d", s.hostIP, port)
	if proto == "tcp" {
		publicURL = fmt.Sprintf("tcp://%s:%d", s.hostIP, port)
	}

	tunnel := &Tunnel{
		ID:         id,
		PublicURL:  publicURL,
		PublicPort: port,
		LocalAddr:  localAddr,
		Proto:      proto,
		CreatedAt:  time.Now(),
		Status:     "online",
	}

	s.mu.Lock()
	s.tunnels[id] = tunnel
	s.reqLogs[id] = []RequestLog{}
	s.listeners[id] = ln
	s.mu.Unlock()

	log.Printf("[tunnel] %s  port=%d  local=%s", id, port, localAddr)

	// Start accepting connections on that port
	go s.serveTunnel(tunnel, ln)

	s.broadcastEvent("tunnel_created", tunnel)
	return tunnel, nil
}

func (s *Server) deleteTunnel(id string) {
	s.mu.Lock()
	tunnel, ok := s.tunnels[id]
	ln := s.listeners[id]
	if ok {
		tunnel.Status = "offline"
		delete(s.tunnels, id)
		delete(s.listeners, id)
	}
	s.mu.Unlock()

	if ln != nil {
		ln.Close()
	}
	if ok {
		log.Printf("[tunnel] deleted %s", id)
		s.broadcastEvent("tunnel_deleted", tunnel)
	}
}

func (s *Server) listTunnels() []*Tunnel {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Tunnel, 0, len(s.tunnels))
	for _, t := range s.tunnels {
		cp := *t
		out = append(out, &cp)
	}
	return out
}

func (s *Server) getTunnel(id string) *Tunnel {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tunnels[id]
}

// ─── Tunnel proxy server ──────────────────────────────────────────────────────

// serveTunnel runs an HTTP server on the allocated port and proxies to localAddr.
func (s *Server) serveTunnel(tunnel *Tunnel, ln net.Listener) {
	target, err := url.Parse("http://" + tunnel.LocalAddr)
	if err != nil {
		log.Printf("[tunnel] bad local addr: %v", err)
		return
	}

	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(502)
		fmt.Fprintf(w, `<!DOCTYPE html>
<html style="background:#0d0d0d;color:#e8e8e8;font-family:monospace;display:flex;align-items:center;justify-content:center;height:100vh;margin:0">
<body style="text-align:center">
<h2 style="color:#00d48b">ngrok-clone</h2>
<p style="color:#999">Tunnel: <b style="color:#fff">%s</b></p>
<p style="color:#ff4d4d">502 Bad Gateway</p>
<p style="color:#666;font-size:13px">Make sure your local server is running on <b>%s</b></p>
</body></html>`, tunnel.ID, tunnel.LocalAddr)
	}

	id := tunnel.ID

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := generateID(12)

		// Count bytes in
		var bytesIn int64
		if r.Body != nil {
			r.Body = &countingReadCloser{ReadCloser: r.Body, n: &bytesIn}
		}

		crw := &capturingRW{ResponseWriter: w, code: 200}

		// CORS headers
		w.Header().Set("Access-Control-Allow-Origin", "*")

		proxy.ServeHTTP(crw, r)

		duration := time.Since(start).Milliseconds()

		// Collect headers
		headers := make(map[string]string)
		for k, v := range r.Header {
			if k != "Authorization" { // skip sensitive
				headers[k] = strings.Join(v, ", ")
			}
		}

		rl := RequestLog{
			ID:         reqID,
			TunnelID:   id,
			Method:     r.Method,
			Path:       r.URL.Path,
			StatusCode: crw.code,
			Duration:   duration,
			BytesIn:    bytesIn,
			BytesOut:   crw.written,
			RemoteAddr: r.RemoteAddr,
			Headers:    headers,
			Timestamp:  time.Now(),
		}

		s.mu.Lock()
		if t := s.tunnels[id]; t != nil {
			t.Requests++
			t.BytesIn += bytesIn
			t.BytesOut += crw.written
		}
		logs := s.reqLogs[id]
		logs = append(logs, rl)
		if len(logs) > 500 {
			logs = logs[len(logs)-500:]
		}
		s.reqLogs[id] = logs
		s.mu.Unlock()

		s.broadcastEvent("request", rl)

		log.Printf("[%s] %s %s %d %dms", id[:6], r.Method, r.URL.Path, crw.code, duration)
	})

	srv := &http.Server{Handler: mux}
	srv.Serve(ln)
}

// ─── Logs ─────────────────────────────────────────────────────────────────────

func (s *Server) getLogs(tunnelID string, limit int) []RequestLog {
	s.mu.RLock()
	defer s.mu.RUnlock()
	logs := s.reqLogs[tunnelID]
	if limit > 0 && len(logs) > limit {
		return logs[len(logs)-limit:]
	}
	out := make([]RequestLog, len(logs))
	copy(out, logs)
	return out
}

// ─── SSE ─────────────────────────────────────────────────────────────────────

func (s *Server) broadcastEvent(event string, data interface{}) {
	b, _ := json.Marshal(map[string]interface{}{"event": event, "data": data})
	msg := fmt.Sprintf("data: %s\n\n", b)
	s.mu.Lock()
	defer s.mu.Unlock()
	alive := s.sseClients[:0]
	for _, ch := range s.sseClients {
		select {
		case ch <- msg:
			alive = append(alive, ch)
		default:
			alive = append(alive, ch)
		}
	}
	s.sseClients = alive
}

// ─── HTTP API handlers ────────────────────────────────────────────────────────

func cors(w http.ResponseWriter) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET,POST,DELETE,OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
}

func (s *Server) handleTunnels(w http.ResponseWriter, r *http.Request) {
	cors(w)
	if r.Method == "OPTIONS" { w.WriteHeader(204); return }
	w.Header().Set("Content-Type", "application/json")

	switch r.Method {
	case "GET":
		json.NewEncoder(w).Encode(s.listTunnels())
	case "POST":
		var req struct {
			LocalAddr string `json:"local_addr"`
			Proto     string `json:"proto"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400); return
		}
		if req.Proto == "" { req.Proto = "http" }
		tunnel, err := s.createTunnel(req.LocalAddr, req.Proto)
		if err != nil {
			http.Error(w, err.Error(), 500); return
		}
		json.NewEncoder(w).Encode(tunnel)
	}
}

func (s *Server) handleTunnelOp(w http.ResponseWriter, r *http.Request) {
	cors(w)
	if r.Method == "OPTIONS" { w.WriteHeader(204); return }

	path := r.URL.Path // /api/tunnels/{id} or /api/tunnels/{id}/requests
	parts := strings.Split(strings.Trim(path, "/"), "/")
	// parts = ["api","tunnels","{id}"] or ["api","tunnels","{id}","requests"]
	if len(parts) < 3 { http.Error(w, "bad path", 400); return }
	id := parts[2]

	if len(parts) >= 4 && parts[3] == "requests" {
		logs := s.getLogs(id, 200)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(logs)
		return
	}

	if r.Method == "DELETE" {
		s.deleteTunnel(id)
		w.WriteHeader(204)
	}
}

func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	ch := make(chan string, 64)

	s.mu.Lock()
	s.sseClients = append(s.sseClients, ch)
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		newClients := make([]chan string, 0, len(s.sseClients))
		for _, c := range s.sseClients {
			if c != ch { newClients = append(newClients, c) }
		}
		s.sseClients = newClients
		s.mu.Unlock()
	}()

	// Send current state immediately
	tunnels := s.listTunnels()
	b, _ := json.Marshal(map[string]interface{}{"event": "init", "data": tunnels})
	fmt.Fprintf(w, "data: %s\n\n", b)
	if f, ok := w.(http.Flusher); ok { f.Flush() }

	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case msg := <-ch:
			fmt.Fprint(w, msg)
			if f, ok := w.(http.Flusher); ok { f.Flush() }
		case <-ticker.C:
			fmt.Fprintf(w, ": ping\n\n")
			if f, ok := w.(http.Flusher); ok { f.Flush() }
		case <-r.Context().Done():
			return
		}
	}
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	cors(w)
	s.mu.RLock()
	defer s.mu.RUnlock()
	var totalReqs, totalBytes int64
	for _, t := range s.tunnels {
		totalReqs += t.Requests
		totalBytes += t.BytesIn + t.BytesOut
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"tunnels":  len(s.tunnels),
		"requests": totalReqs,
		"bytes":    totalBytes,
		"host_ip":  s.hostIP,
		"uptime":   time.Since(startTime).Seconds(),
	})
}

var startTime = time.Now()

// ─── Helpers ──────────────────────────────────────────────────────────────────

func generateID(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)[:n]
}

type countingReadCloser struct {
	io.ReadCloser
	n *int64
}
func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	*c.n += int64(n)
	return n, err
}

type capturingRW struct {
	http.ResponseWriter
	code    int
	written int64
}
func (c *capturingRW) WriteHeader(code int) { c.code = code; c.ResponseWriter.WriteHeader(code) }
func (c *capturingRW) Write(b []byte) (int, error) {
	n, err := c.ResponseWriter.Write(b)
	c.written += int64(n)
	return n, err
}

// getOutboundIP returns the machine's LAN IP address.
func getOutboundIP() string {
	// Dial an external address (doesn't actually send packets)
	conn, err := net.Dial("udp", "8.8.8.8:80")
	if err != nil {
		return "127.0.0.1"
	}
	defer conn.Close()
	return conn.LocalAddr().(*net.UDPAddr).IP.String()
}

// ─── Main ─────────────────────────────────────────────────────────────────────

func main() {
	dashPort  := flag.Int("port",       4040,  "Dashboard port")
	startPort := flag.Int("start-port", 7000,  "First tunnel port")
	hostIP    := flag.String("ip",      "",    "Override host IP (auto-detect by default)")
	flag.Parse()

	ip := *hostIP
	if ip == "" {
		ip = getOutboundIP()
	}

	srv := NewServer(ip, *dashPort, *startPort)

	log.Printf("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	log.Printf("  ngrok-clone server")
	log.Printf("  Dashboard : http://localhost:%d", *dashPort)
	log.Printf("  Host IP   : %s  (devices on same WiFi use this)", ip)
	log.Printf("  Tunnels   : ports %d+", *startPort)
	log.Printf("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

	mux := http.NewServeMux()

	mux.HandleFunc("/api/tunnels", srv.handleTunnels)
	mux.HandleFunc("/api/tunnels/", srv.handleTunnelOp)
	mux.HandleFunc("/api/events",  srv.handleSSE)
	mux.HandleFunc("/api/stats",   srv.handleStats)
	mux.HandleFunc("/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" || r.URL.Path == "/index.html" {
			http.ServeFile(w, r, "static/index.html")
			return
		}
		http.ServeFile(w, r, "static"+r.URL.Path)
	}))

	// Auto-create demo tunnel pointing to echo server
	go func() {
		time.Sleep(500 * time.Millisecond)
		go startEchoServer(8888)
		time.Sleep(300 * time.Millisecond)
		t, err := srv.createTunnel("localhost:8888", "http")
		if err == nil {
			log.Printf("  Demo tunnel: %s -> localhost:8888", t.PublicURL)
			log.Printf("  Try: curl %s/hello", t.PublicURL)
		}
	}()

	addr := fmt.Sprintf("0.0.0.0:%d", *dashPort)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}

// startEchoServer — tiny demo backend
func startEchoServer(port int) {
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		log.Printf("[echo] port %d busy, skipping demo server", port)
		return
	}
	log.Printf("[echo] demo server on :%d", port)

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		headers := make(map[string]string)
		for k, v := range r.Header { headers[k] = strings.Join(v, ", ") }
		body, _ := io.ReadAll(r.Body)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"message": "Hello from ngrok-clone echo server!",
			"method":  r.Method,
			"path":    r.URL.Path,
			"query":   r.URL.RawQuery,
			"headers": headers,
			"body":    string(body),
			"time":    time.Now().Format(time.RFC3339),
		})
	})
	http.Serve(ln, mux)
}
