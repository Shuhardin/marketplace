package main

import (
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"sync/atomic"
	"time"
)

func main() {
	secret := []byte(os.Getenv("JWT_SECRET"))
	if len(secret) == 0 {
		log.Fatal("JWT_SECRET не задан")
	}

	catalogProxies := []*httputil.ReverseProxy{
		httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: "catalog-1:8082"}),
		httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: "catalog-2:8083"}),
	}

	var catalogCounter atomic.Uint64
	catalogProxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		index := (catalogCounter.Add(1) - 1) % 2
		catalogProxies[index].ServeHTTP(w, r)
	})

	mux := http.NewServeMux()

	authTarget := &url.URL{Scheme: "http", Host: "auth:8081"}
	authProxy := httputil.NewSingleHostReverseProxy(authTarget)
	authHandler := http.StripPrefix("/auth", authProxy)

	mux.Handle("POST /auth/register", authHandler)
	loginLimiter := newRateLimiter(5, 15*time.Minute)
	mux.Handle("POST /auth/login", loginLimiter.middleware(authHandler))
	mux.Handle("GET /auth/health", authHandler)
	mux.Handle("GET /auth/api-docs/", authHandler)
	mux.Handle("GET /auth/me", requireAuth(secret, authHandler))

	catalogForward := http.StripPrefix("/api/catalog", catalogProxy)
	catalogHandler := requireAuth(secret, catalogForward)
	mux.Handle("POST /api/catalog/products", catalogHandler)
	mux.Handle("GET /api/catalog/products", catalogHandler)
	mux.Handle("GET /api/catalog/products/{id}", catalogHandler)
	mux.Handle("PUT /api/catalog/products/{id}", catalogHandler)
	mux.Handle("DELETE /api/catalog/products/{id}", catalogHandler)

	mux.Handle("GET /api/catalog/health", catalogForward)
	mux.Handle("GET /api/catalog/api-docs/", catalogForward)

	orderTarget := &url.URL{Scheme: "http", Host: "order:8084"}
	orderProxy := httputil.NewSingleHostReverseProxy(orderTarget)
	orderHandler := requireAuth(secret, orderProxy)

	mux.Handle("/api/orders", orderHandler)
	mux.Handle("/api/orders/", orderHandler)
	mux.Handle("GET /api/orders/health", http.StripPrefix("/api/orders", orderProxy))
	mux.Handle("GET /check-payment/{orderId}", orderHandler)

	graphqlTarget := &url.URL{Scheme: "http", Host: "graphql:8085"}
	graphqlProxy := httputil.NewSingleHostReverseProxy(graphqlTarget)
	mux.Handle("/graphql", requireAuth(secret, graphqlProxy))

	analyticsTarget := &url.URL{Scheme: "http", Host: "analytics:8088"}
	analyticsProxy := httputil.NewSingleHostReverseProxy(analyticsTarget)
	mux.Handle("GET /analytics/summary", requireAuth(secret, analyticsProxy))

	generalLimiter := newRateLimiter(100, 15*time.Minute)

	log.Println("Gateway слушает порт 8091")
	log.Fatal(http.ListenAndServe(":8091", generalLimiter.middleware(mux)))
}
