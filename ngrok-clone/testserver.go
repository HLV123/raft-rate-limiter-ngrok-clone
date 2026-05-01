package main

import (
	"fmt"
	"net"
	"net/http"
)

func freePort() int {
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		return 0
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func main() {
	port := freePort()
	addr := fmt.Sprintf(":%d", port)
	fmt.Printf("Server running on http://localhost%s\n", addr)

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		fmt.Fprintf(w, `<!DOCTYPE html>
<html>
<head><title>Test Page</title>
<style>
  body { font-family: sans-serif; display: flex; flex-direction: column;
         align-items: center; justify-content: center; height: 100vh;
         margin: 0; background: #f5f5f5; }
  h2 { margin-bottom: 24px; }
  .row { display: flex; gap: 12px; }
  button { padding: 10px 24px; font-size: 15px; border: none;
           border-radius: 6px; cursor: pointer; }
  .btn-a { background: #3b82f6; color: #fff; }
  .btn-b { background: #10b981; color: #fff; }
  .btn-c { background: #ef4444; color: #fff; }
  button:hover { opacity: 0.85; }
  #msg { margin-top: 20px; font-size: 14px; color: #555; }
</style>
</head>
<body>
  <h2>Running on port <b>%d</b></h2>
  <div class="row">
    <button class="btn-a" onclick="log('Button A clicked')">Button A</button>
    <button class="btn-b" onclick="log('Button B clicked')">Button B</button>
    <button class="btn-c" onclick="log('Button C clicked')">Button C</button>
  </div>
  <div id="msg"></div>
  <script>
    function log(msg) { document.getElementById('msg').textContent = msg; }
  </script>
</body>
</html>`, port)
	})

	http.ListenAndServe(addr, nil)
}
