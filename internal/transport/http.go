package transport

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"

	"orderflow/internal/domain"
	"orderflow/internal/order"
	"orderflow/internal/product"
)

const maxBody = 1 << 20

// writeJSON отправляет HTTP-ответ в формате JSON
func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

// errorStatus сопоставляет доменные ошибки с HTTP-кодами
func errorStatus(err error) (int, string) {
	switch {
	case errors.Is(err, domain.ErrInvalid):
		return http.StatusBadRequest, "invalid input"
	case errors.Is(err, domain.ErrNotFound):
		return http.StatusNotFound, "not found"
	case errors.Is(err, domain.ErrConflict), errors.Is(err, domain.ErrUnavailable):
		return http.StatusConflict, err.Error()
	case errors.Is(err, domain.ErrUpstream):
		return http.StatusServiceUnavailable, "product service unavailable"
	default:
		log.Printf("request: %v", err)
		return http.StatusInternalServerError, "internal error"
	}
}

// respond возвращает результат операции или единообразную ошибку
func respond(w http.ResponseWriter, status int, data any, err error) {
	if err != nil {
		code, message := errorStatus(err)
		writeJSON(w, code, map[string]string{"error": message})
		return
	}
	if status == http.StatusNoContent {
		w.WriteHeader(status)
		return
	}
	writeJSON(w, status, data)
}

// decode проверяет JSON, неизвестные поля и ограничение размера запроса
func decode(w http.ResponseWriter, r *http.Request, target any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(target); err != nil {
		respond(w, 0, nil, domain.ErrInvalid)
		return false
	}
	if err := d.Decode(new(any)); err != io.EOF {
		respond(w, 0, nil, domain.ErrInvalid)
		return false
	}
	return true
}

// cors разрешает запросы Swagger UI, запущенного на отдельном порту
func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.Header().Set("Access-Control-Allow-Methods", "GET,POST,PUT,PATCH,DELETE,OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// health отвечает на запрос проверки доступности HTTP-сервера
func health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// ProductRoutes регистрирует REST-операции каталога и складских остатков
func ProductRoutes(s *product.Service) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", health)
	mux.HandleFunc("GET /api/products", func(w http.ResponseWriter, r *http.Request) {
		data, err := s.List(r.Context())
		respond(w, http.StatusOK, data, err)
	})
	mux.HandleFunc("GET /api/products/{id}", func(w http.ResponseWriter, r *http.Request) {
		data, err := s.Get(r.Context(), r.PathValue("id"))
		respond(w, http.StatusOK, data, err)
	})
	mux.HandleFunc("POST /api/products", func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Name        string `json:"name"`
			Description string `json:"description"`
			PriceCents  int64  `json:"price_cents"`
			Quantity    int    `json:"quantity"`
		}
		if !decode(w, r, &input) {
			return
		}
		data, err := s.Create(r.Context(), domain.Product{Name: input.Name, Description: input.Description, PriceCents: input.PriceCents, Quantity: input.Quantity})
		respond(w, http.StatusCreated, data, err)
	})
	mux.HandleFunc("PUT /api/products/{id}", func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Name        string `json:"name"`
			Description string `json:"description"`
			PriceCents  int64  `json:"price_cents"`
		}
		if !decode(w, r, &input) {
			return
		}
		data, err := s.Update(r.Context(), r.PathValue("id"), domain.Product{Name: input.Name, Description: input.Description, PriceCents: input.PriceCents})
		respond(w, http.StatusOK, data, err)
	})
	mux.HandleFunc("PATCH /api/products/{id}/stock", func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Quantity *int `json:"quantity"`
		}
		if !decode(w, r, &input) {
			return
		}
		if input.Quantity == nil {
			respond(w, 0, nil, domain.ErrInvalid)
			return
		}
		data, err := s.SetStock(r.Context(), r.PathValue("id"), *input.Quantity)
		respond(w, http.StatusOK, data, err)
	})
	mux.HandleFunc("DELETE /api/products/{id}", func(w http.ResponseWriter, r *http.Request) {
		respond(w, http.StatusNoContent, nil, s.Delete(r.Context(), r.PathValue("id")))
	})
	return cors(mux)
}

// OrderRoutes регистрирует REST-операции с заказами
func OrderRoutes(s *order.Service) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", health)
	mux.HandleFunc("GET /api/orders", func(w http.ResponseWriter, r *http.Request) {
		data, err := s.List(r.Context())
		respond(w, http.StatusOK, data, err)
	})
	mux.HandleFunc("GET /api/orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		data, err := s.Get(r.Context(), r.PathValue("id"))
		respond(w, http.StatusOK, data, err)
	})
	mux.HandleFunc("POST /api/orders", func(w http.ResponseWriter, r *http.Request) {
		var input domain.CreateOrder
		if !decode(w, r, &input) {
			return
		}
		data, err := s.Create(r.Context(), input)
		respond(w, http.StatusAccepted, data, err)
	})
	mux.HandleFunc("POST /api/orders/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		data, err := s.Cancel(r.Context(), r.PathValue("id"))
		respond(w, http.StatusOK, data, err)
	})
	mux.HandleFunc("POST /api/orders/{id}/complete", func(w http.ResponseWriter, r *http.Request) {
		data, err := s.Complete(r.Context(), r.PathValue("id"))
		respond(w, http.StatusOK, data, err)
	})
	return cors(mux)
}
