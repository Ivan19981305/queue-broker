package main

import (
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type broker struct {
	mu      sync.Mutex
	msgs    map[string][]string
	waiters map[string][]chan string
}

func newBroker() *broker {
	return &broker{
		msgs:    map[string][]string{},
		waiters: map[string][]chan string{},
	}
}

func (b *broker) put(name, msg string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ws := b.waiters[name]; len(ws) > 0 {
		ws[0] <- msg // канал буферизован (cap 1) — отправка не блокирует
		b.waiters[name] = ws[1:]
		return
	}
	b.msgs[name] = append(b.msgs[name], msg)
}

func (b *broker) get(name string, timeout time.Duration) (string, bool) {
	b.mu.Lock()
	if q := b.msgs[name]; len(q) > 0 {
		msg := q[0]
		b.msgs[name] = q[1:]
		b.mu.Unlock()
		return msg, true
	}
	if timeout <= 0 {
		b.mu.Unlock()
		return "", false
	}
	ch := make(chan string, 1)
	b.waiters[name] = append(b.waiters[name], ch)
	b.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case msg := <-ch:
		return msg, true
	case <-timer.C:
	}

	// Таймаут: снимаем себя из очереди ожидающих.
	b.mu.Lock()
	ws := b.waiters[name]
	for i, c := range ws {
		if c == ch {
			b.waiters[name] = append(ws[:i], ws[i+1:]...)
			b.mu.Unlock()
			return "", false
		}
	}
	b.mu.Unlock()
	return <-ch, true // нас уже сняли — значит put успел положить сообщение
}

func parseTimeout(r *http.Request) (time.Duration, bool) {
	q := r.URL.Query()
	if !q.Has("timeout") {
		return 0, true
	}
	n, err := strconv.Atoi(q.Get("timeout"))
	if err != nil || n < 0 {
		return 0, false
	}
	return time.Duration(n) * time.Second, true
}

func main() {
	if len(os.Args) != 2 {
		os.Stderr.WriteString("usage: broker <port>\n")
		os.Exit(1)
	}
	b := newBroker()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/")
		if name == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch r.Method {
		case http.MethodPut:
			q := r.URL.Query()
			if !q.Has("v") {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			b.put(name, q.Get("v"))
		case http.MethodGet:
			timeout, ok := parseTimeout(r)
			if !ok {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if msg, ok := b.get(name, timeout); ok {
				_, _ = w.Write([]byte(msg))
			} else {
				w.WriteHeader(http.StatusNotFound)
			}
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	addr := ":" + strings.TrimPrefix(os.Args[1], ":")
	if err := http.ListenAndServe(addr, nil); err != nil {
		os.Stderr.WriteString(err.Error() + "\n")
		os.Exit(1)
	}
}
