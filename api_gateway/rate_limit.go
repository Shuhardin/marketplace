package main

import (
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type rateLimiter struct {
	mu      sync.Mutex
	hits    map[string]int
	limit   int
	window  time.Duration
	resetAt time.Time
}

func newRateLimiter(limit int, window time.Duration) *rateLimiter {
	return &rateLimiter{
		limit:  limit,
		window: window,
	}
}

func (l *rateLimiter) allow(ip string) (bool, int, time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	if !now.Before(l.resetAt) {
		l.hits = make(map[string]int)
		l.resetAt = now.Add(l.window)
	}

	if l.hits[ip] >= l.limit {
		return false, 0, l.resetAt
	}

	l.hits[ip]++
	return true, l.limit - l.hits[ip], l.resetAt
}

func (l *rateLimiter) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" && r.Method == http.MethodGet {
			next.ServeHTTP(w, r)
			return
		}

		ip := r.Header.Get("X-Real-IP")
		if ip == "" {
			host, _, err := net.SplitHostPort(r.RemoteAddr)
			if err == nil {
				ip = host
			} else {
				ip = r.RemoteAddr
			}
		}

		allowed, remaining, resetAt := l.allow(ip)

		w.Header().Set("X-RateLimit-Limit", strconv.Itoa(l.limit))
		w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(remaining))
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))

		if !allowed {
			http.Error(w, "Слишком много запросов", http.StatusTooManyRequests)
			return
		}

		next.ServeHTTP(w, r)
	})
}
