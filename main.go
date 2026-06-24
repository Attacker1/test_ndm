package main

import (
	"flag"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type queue struct {
	msgs    []string
	waiters []chan string
}

var (
	mu     sync.Mutex
	queues = map[string]*queue{}
)

func get(name string) *queue {
	q := queues[name]
	if q == nil {
		q = &queue{}
		queues[name] = q
	}
	return q
}

func put(name, v string) {
	mu.Lock()
	q := get(name)
	if len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters = q.waiters[1:]
		mu.Unlock()
		w <- v
		return
	}
	q.msgs = append(q.msgs, v)
	mu.Unlock()
}

func take(name string, timeout time.Duration) (string, bool) {
	mu.Lock()
	q := get(name)
	if len(q.msgs) > 0 {
		m := q.msgs[0]
		q.msgs = q.msgs[1:]
		mu.Unlock()
		return m, true
	}
	if timeout <= 0 {
		mu.Unlock()
		return "", false
	}
	ch := make(chan string, 1)
	q.waiters = append(q.waiters, ch)
	mu.Unlock()

	select {
	case m := <-ch:
		return m, true
	case <-time.After(timeout):
		mu.Lock()
		select {
		case m := <-ch:
			mu.Unlock()
			return m, true
		default:
			for i, w := range q.waiters {
				if w == ch {
					q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
					break
				}
			}
			mu.Unlock()
			return "", false
		}
	}
}

func handler(w http.ResponseWriter, r *http.Request) {
	name := strings.Trim(r.URL.Path, "/")
	if name == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodPut:
		v := r.URL.Query().Get("v")
		if v == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		put(name, v)
	case http.MethodGet:
		timeout, _ := strconv.Atoi(r.URL.Query().Get("timeout"))
		m, ok := take(name, time.Duration(timeout)*time.Second)
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Write([]byte(m))
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	port := flag.String("port", "8080", "port to listen on")
	flag.Parse()

	http.HandleFunc("/", handler)
	if err := http.ListenAndServe(":"+*port, nil); err != nil {
		panic(err)
	}
}
