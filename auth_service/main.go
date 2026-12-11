// @title Auth Service API
// @version 1.0
// @description API для регистрации и входа пользователей
// @host localhost
// @BasePath /
package main

import (
	"context"
	"crypto/rand"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	_ "auth_service/docs"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/hashicorp/consul/api"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	swaggerFiles "github.com/swaggo/files"
	ginSwagger "github.com/swaggo/gin-swagger"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/crypto/bcrypt"
)

type User struct {
	ID           string
	Username     string
	PasswordHash []byte
	Role         string
}

var jwtSecret []byte

var users = make(map[string]User)
var usersMutex sync.Mutex

type AuthRequest struct {
	Email    string `json:"email" binding:"required,email"`
	Username string `json:"username"`
	Password string `json:"password" binding:"required"`
	Role     string `json:"role" binding:"omitempty,oneof=user admin"`
}

// Register godoc
// @Summary Регистрация пользователя
// @Description Создаёт нового пользователя
// @Tags auth
// @Accept json
// @Produce json
// @Param request body AuthRequest true "Данные пользователя"
// @Success 201 {object} map[string]string
// @Failure 400 {object} map[string]string
// @Failure 409 {object} map[string]string
func register(c *gin.Context) {
	var req AuthRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Проверьте почту и пароль"})
		return
	}

	if req.Role == "" {
		req.Role = "user"
	}

	if req.Role == "admin" {
		code := os.Getenv("ADMIN_REGISTRATION_CODE")
		if code == "" || c.GetHeader("X-Admin-Code") != code {
			c.JSON(http.StatusForbidden, gin.H{"error": "Неверный код регистрации админа"})
			return
		}
	}

	usersMutex.Lock()
	defer usersMutex.Unlock()

	if _, exists := users[req.Email]; exists {
		c.JSON(http.StatusConflict, gin.H{"error": "Пользователь с такой почтой уже существует"})
		return
	}

	hashedPassword, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Ошибка хеширования пароля"})
		return
	}

	users[req.Email] = User{
		ID:           rand.Text(),
		Username:     req.Username,
		PasswordHash: hashedPassword,
		Role:         req.Role,
	}
	c.JSON(http.StatusCreated, gin.H{"message": "Пользователь создан"})
}

// Login godoc
// @Summary Вход пользователя
// @Description Проверяет логин/пароль и возвращает JWT
// @Tags auth
// @Accept json
// @Produce json
// @Param request body AuthRequest true "Данные пользователя"
// @Success 200 {object} map[string]string
// @Failure 400 {object} map[string]string
// @Failure 401 {object} map[string]string
// @Router /login [post]
func login(c *gin.Context) {
	var req AuthRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "email и password обязательны"})
		return
	}

	usersMutex.Lock()
	user, exists := users[req.Email]
	usersMutex.Unlock()

	if !exists {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "Неверный логин или пароль"})
		return
	}

	if err := bcrypt.CompareHashAndPassword(user.PasswordHash, []byte(req.Password)); err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "неправильный пароль"})
		return
	}

	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub":  user.ID,
		"role": user.Role,
		"exp":  time.Now().Add(time.Hour * 24).Unix(),
	})

	tokenString, err := token.SignedString(jwtSecret)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "Ошибка создания токена"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"token": tokenString})
}

// Me godoc
// @Summary Получить информацию о текущем пользователе
// @Description Возвращает username из JWT-токена
// @Tags auth
// @Produce json
// @Security BearerAuth
// @Success 200 {object} map[string]string
// @Failure 401 {object} map[string]string
// @Router /me [get]
func me(c *gin.Context) {
	userID := c.GetHeader("X-User-Id")
	if userID == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "Нет ID пользователя"})
		return
	}

	usersMutex.Lock()
	defer usersMutex.Unlock()

	for _, user := range users {
		if user.ID == userID {
			c.JSON(http.StatusOK, gin.H{
				"id":       user.ID,
				"username": user.Username,
				"role":     user.Role,
			})
			return
		}
	}

	c.JSON(http.StatusNotFound, gin.H{"error": "Пользователь не найден"})
}

func healthCheck(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func registerInConsul() {
	consulAddr := os.Getenv("CONSUL_ADDR")
	if consulAddr == "" {
		consulAddr = "localhost:8500"
	}
	config := api.DefaultConfig()
	config.Address = consulAddr

	client, err := api.NewClient(config)
	if err != nil {
		slog.Error("Не удалось подключиться к Consul", "error", err)
		return
	}

	name := os.Getenv("INSTANCE_NAME")
	if name == "" {
		name = "auth-local"
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = "8081"
	}

	registration := &api.AgentServiceRegistration{
		ID:      name,
		Name:    "auth",
		Address: name,
		Port:    8081,
		Check: &api.AgentServiceCheck{
			HTTP:     "http://" + name + ":" + port + "/health",
			Interval: "10s",
			Timeout:  "5s",
		},
	}

	err = client.Agent().ServiceRegister(registration)
	if err != nil {
		slog.Error("Ошибка регистрации в Consul", "error", err)
		return
	}

	slog.Info("Зарегестрирован в Consul", "instance", name)

}

func loggingMiddleware(c *gin.Context) {
	start := time.Now()

	c.Next()

	status := c.Writer.Status()
	method := c.Request.Method
	endpoint := c.FullPath()
	statusCode := strconv.Itoa(status)
	duration := time.Since(start).Seconds()

	httpRequestsTotal.WithLabelValues(method, endpoint, statusCode).Inc()

	httpRequestDuration.WithLabelValues(method, endpoint).Observe(duration)

	if status >= 400 {
		errorsTotal.WithLabelValues(method, endpoint, statusCode).Inc()
	}
	level := slog.LevelInfo

	if status >= 500 {
		level = slog.LevelError
	} else if status >= 400 {
		level = slog.LevelWarn
	}

	span := trace.SpanFromContext(c.Request.Context())
	traceID := span.SpanContext().TraceID().String()

	slog.Log(c.Request.Context(), level, "HTTP request",
		"method", c.Request.Method,
		"endpoint", c.Request.URL.Path,
		"status", status,
		"duration", time.Since(start).String(),
		"trace_id", traceID,
	)
}

func main() {
	handler := slog.NewJSONHandler(os.Stdout, nil)
	logger := slog.New(handler).With("service_name", "auth")
	slog.SetDefault(logger)

	provider := initTracing()
	defer provider.Shutdown(context.Background())

	initMetrics()

	jwtSecret = []byte(os.Getenv("JWT_SECRET"))
	if len(jwtSecret) == 0 {
		slog.Error("JWT_SECRET не задан")
		os.Exit(1)
	}

	registerInConsul()

	r := gin.New()
	r.Use(otelgin.Middleware("auth"))
	r.Use(loggingMiddleware)
	r.Use(gin.Recovery())

	r.GET("/health", healthCheck)

	r.POST("/register", register)
	r.POST("/login", login)

	r.GET("/me", me)

	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	port := os.Getenv("PORT")
	if port == "" {
		port = "8081"
	}

	// Swagger UI
	r.GET("/api-docs/*any", ginSwagger.WrapHandler(swaggerFiles.Handler))
	r.Run(":" + port)
}
