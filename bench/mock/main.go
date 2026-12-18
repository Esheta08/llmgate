// A stand-in for an LLM provider with a fixed, known delay, so a load test measures the gateway and not a model.
// OpenAI format. Answers after LATENCY_MS; streams 20 chunks, 10 ms apart, the first after LATENCY_MS.
package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

const usage = `"usage":{"prompt_tokens":20,"completion_tokens":40,"total_tokens":60}`

func main() {
	ms, _ := strconv.Atoi(os.Getenv("LATENCY_MS"))
	latency := time.Duration(ms) * time.Millisecond
	http.HandleFunc("/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		time.Sleep(latency)
		if !strings.Contains(string(body), `"stream":true`) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"id":"c","object":"chat.completion","created":1,"model":"mock","choices":[{"index":0,"message":{"role":"assistant","content":"%s"},"finish_reason":"stop"}],%s}`,
				strings.Repeat("word ", 40), usage)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		f := w.(http.Flusher)
		head := `data: {"id":"c","object":"chat.completion.chunk","created":1,"model":"mock","choices":[`
		for i := 0; i < 20; i++ {
			fmt.Fprint(w, head+`{"index":0,"delta":{"content":"word word "},"finish_reason":null}]}`+"\n\n")
			f.Flush()
			time.Sleep(10 * time.Millisecond)
		}
		fmt.Fprint(w, head+`{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\n"+head+`],`+usage+"}\n\ndata: [DONE]\n\n")
	})
	http.ListenAndServe(":9000", nil)
}
