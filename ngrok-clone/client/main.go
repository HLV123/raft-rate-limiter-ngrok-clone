package main

// ngrok-clone client agent
// Usage:
//   go run client/main.go http 3000          -- tunnel localhost:3000
//   go run client/main.go http localhost:8080 -- tunnel localhost:8080

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const serverURL = "http://localhost:4040"

type Tunnel struct {
	ID        string    `json:"id"`
	PublicURL string    `json:"public_url"`
	LocalAddr string    `json:"local_addr"`
	Proto     string    `json:"proto"`
	CreatedAt time.Time `json:"created_at"`
}

func main() {
	if len(os.Args) < 3 {
		fmt.Println("ngrok-clone - Secure Tunnels")
		fmt.Println()
		fmt.Println("Usage:")
		fmt.Println("  go run client/main.go http 3000")
		fmt.Println("  go run client/main.go http localhost:8080")
		fmt.Println()
		fmt.Println("Open the dashboard at: http://localhost:4040")
		os.Exit(1)
	}

	proto     := os.Args[1]
	localAddr := os.Args[2]

	// Normalize addr
	if !strings.Contains(localAddr, ":") {
		localAddr = "localhost:" + localAddr
	}

	fmt.Printf("\n  ngrok-clone — Secure Tunnels\n\n")
	fmt.Printf("  Creating tunnel: %s → %s\n", proto, localAddr)

	// Create tunnel via API
	body, _ := json.Marshal(map[string]string{
		"local_addr": localAddr,
		"proto":      proto,
	})

	resp, err := http.Post(serverURL+"/api/tunnels", "application/json",
		strings.NewReader(string(body)))
	if err != nil {
		fmt.Printf("\n  ERROR: Cannot connect to ngrok-clone server at %s\n", serverURL)
		fmt.Println("  Make sure the server is running:")
		fmt.Println("    go run server/main.go")
		os.Exit(1)
	}
	defer resp.Body.Close()

	data, _ := io.ReadAll(resp.Body)
	var tunnel Tunnel
	if err := json.Unmarshal(data, &tunnel); err != nil {
		fmt.Println("  ERROR: Failed to parse server response")
		os.Exit(1)
	}

	fmt.Println()
	fmt.Println("  ┌────────────────────────────────────────────┐")
	fmt.Printf("  │  Status:     online                        │\n")
	fmt.Printf("  │  Tunnel ID:  %-30s │\n", tunnel.ID)
	fmt.Printf("  │  Forwarding: %-30s │\n", tunnel.PublicURL)
	fmt.Printf("  │  Local:      %-30s │\n", "→ "+tunnel.LocalAddr)
	fmt.Printf("  │  Dashboard:  %-30s │\n", "http://localhost:4040")
	fmt.Println("  └────────────────────────────────────────────┘")
	fmt.Println()
	fmt.Printf("  Inspect traffic: http://localhost:4040\n")
	fmt.Println()
	fmt.Println("  Press Ctrl+C to quit...")

	// Keep running until Ctrl+C
	// In a real implementation, this would maintain a WebSocket connection
	// to the server and handle traffic. For this demo, the server handles
	// the proxying directly.
	ch := make(chan struct{})
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		for {
			select {
			case <-ticker.C:
				// Poll tunnel status
				r, err := http.Get(serverURL + "/api/tunnels")
				if err == nil {
					r.Body.Close()
				}
			case <-ch:
				return
			}
		}
	}()

	// Wait for interrupt
	select {}
}
