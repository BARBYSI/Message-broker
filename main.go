package main

import (
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type waiter struct {
	ch chan string
}

type queue struct {
	msgs    []string
	waiters []*waiter
}

var (
	mu     sync.Mutex
	queues = map[string]*queue{}
)

func main() {
	if len(os.Args) != 2 {
		os.Exit(1)
	}
	if err := http.ListenAndServe(":"+os.Args[1], http.HandlerFunc(handler)); err != nil {
		os.Exit(1)
	}
}

func handler(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/")
	if name == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	switch r.Method {
	case http.MethodPut:
		put(w, r, name)
	case http.MethodGet:
		get(w, r, name)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func put(w http.ResponseWriter, r *http.Request, name string) {
	values, ok := r.URL.Query()["v"]
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	mu.Lock()
	q := getQueue(name)
	if len(q.waiters) > 0 {
		x := q.waiters[0]
		q.waiters = q.waiters[1:]
		x.ch <- values[0]
	} else {
		q.msgs = append(q.msgs, values[0])
	}
	mu.Unlock()
}

func get(w http.ResponseWriter, r *http.Request, name string) {
	timeout := 0
	if raw := r.URL.Query().Get("timeout"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		timeout = n
	}

	mu.Lock()
	q := getQueue(name)
	if len(q.msgs) > 0 {
		msg := q.msgs[0]
		q.msgs = q.msgs[1:]
		mu.Unlock()
		_, _ = w.Write([]byte(msg))
		return
	}
	if timeout == 0 {
		mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
		return
	}

	x := &waiter{ch: make(chan string, 1)}
	q.waiters = append(q.waiters, x)
	mu.Unlock()

	timer := time.NewTimer(time.Duration(timeout) * time.Second)
	defer timer.Stop()

	select {
	case msg := <-x.ch:
		_, _ = w.Write([]byte(msg))
	case <-timer.C:
		if removeWaiter(name, x) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(<-x.ch))
	case <-r.Context().Done():
		if !removeWaiter(name, x) {
			<-x.ch
		}
	}
}

func getQueue(name string) *queue {
	q := queues[name]
	if q == nil {
		q = &queue{}
		queues[name] = q
	}
	return q
}

func removeWaiter(name string, x *waiter) bool {
	mu.Lock()
	defer mu.Unlock()

	q := queues[name]
	for i, w := range q.waiters {
		if w == x {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			return true
		}
	}
	return false
}
