package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"sync"
	"time"
)

type Response struct {
	Time   string `json:"time"`
	Client string `json:"client"`
	Status string `json:"status"`
	Port   string `json:"port"`
	Body   string `json:"body"`
}

// logJSON writes one JSON object per line. log.Logger holds a mutex, so this is
// safe to call from many goroutines at once.
func logJSON(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		log.Println(`{"error":"marshal failed"}`)
		return
	}
	log.Println(string(b))
}

func main() {

	httpClient := &http.Client{
		Timeout: 5 * time.Second,
	}

	client := "test-client-1"
	portList := []string{"8081", "8082", "8083", "8084"}
	logFile, err := os.Create("client.log") // truncates on every run
	if err != nil {
		fmt.Println("error opening log file:", err)
		return
	}
	defer logFile.Close()
	log.SetOutput(logFile)
	log.SetFlags(0) // no prefix: every line is a bare JSON object

	var wg sync.WaitGroup

	for i := 0; i < 1000; i++ {
		n := rand.Intn(4)
		if n < 0 || n >= len(portList) {
			fmt.Println("error: index out of range")
			continue
		}
		port := portList[n]

		wg.Add(1)
		go func(p string) {
			defer wg.Done()

			req, err := http.NewRequest("GET", "http://localhost:"+p+"/hello", nil)
			if err != nil {
				logJSON(map[string]string{"error": err.Error(), "port": p})
				return
			}
			req.Header.Set("X-Client-ID", client)

			resp, err := httpClient.Do(req)
			if err != nil {
				logJSON(map[string]string{"error": err.Error(), "port": p})
				return
			}
			defer resp.Body.Close()

			body, err := io.ReadAll(resp.Body)
			if err != nil {
				logJSON(map[string]string{"error": err.Error(), "port": p})
				return
			}

			logJSON(Response{
				Time:   time.Now().Format(time.RFC3339Nano),
				Client: client,
				Status: resp.Status,
				Port:   p,
				Body:   string(body),
			})
		}(port)

		if i%100 == 0 {
			fmt.Println("waiting 1 second...")
			time.Sleep(1 * time.Second)
		}
	}

	wg.Wait() // don't exit while requests are still in flight
	fmt.Println("done, see client.log")
}
