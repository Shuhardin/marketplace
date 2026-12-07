package main

import (
	"errors"
	"net/http"
	"strings"

	"github.com/golang-jwt/jwt/v5"
)

func validateToken(authorization string, secret []byte) (string, string, error) {
	scheme, tokenString, found := strings.Cut(authorization, " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || tokenString == "" {
		return "", "", errors.New("Ожидается Authorization: Bearer <token>")
	}

	claims := jwt.MapClaims{}
	_, err := jwt.ParseWithClaims(tokenString, claims, func(_ *jwt.Token) (any, error) {
		return secret, nil
	}, jwt.WithValidMethods([]string{"HS256"}), jwt.WithExpirationRequired())
	if err != nil {
		return "", "", err
	}

	userID, err := claims.GetSubject()
	if err != nil || userID == "" {
		return "", "", errors.New("в токене некорректный sub")
	}

	role, ok := claims["role"].(string)
	if !ok || (role != "user" && role != "admin") {
		return "", "", errors.New("Некорректная роль в токене")
	}

	return userID, role, nil
}

func requireAuth(secret []byte, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		userID, role, err := validateToken(r.Header.Get("Authorization"), secret)
		if err != nil {
			http.Error(w, "Требуется действительный токен", http.StatusUnauthorized)
			return
		}

		r.Header.Set("X-User-Id", userID)
		r.Header.Set("X-User-Role", role)
		next.ServeHTTP(w, r)
	})
}
