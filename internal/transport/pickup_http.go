package transport

import (
	"net/http"

	"orderflow/internal/domain"
	"orderflow/internal/pickup"
)

func PickupRoutes(s *pickup.Service) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", health)
	mux.HandleFunc("POST /api/pickup/slots", func(w http.ResponseWriter, r *http.Request) {
		var input domain.CreateSlot
		if !decode(w, r, &input) {
			return
		}
		data, err := s.Create(r.Context(), input)
		respond(w, http.StatusCreated, data, err)
	})
	mux.HandleFunc("GET /api/pickup/slots", func(w http.ResponseWriter, r *http.Request) {
		data, err := s.List(r.Context())
		respond(w, http.StatusOK, data, err)
	})
	mux.HandleFunc("GET /api/pickup/slots/{id}", func(w http.ResponseWriter, r *http.Request) {
		data, err := s.Get(r.Context(), r.PathValue("id"))
		respond(w, http.StatusOK, data, err)
	})
	mux.HandleFunc("PATCH /api/pickup/slots/{id}/capacity", func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Capacity int `json:"capacity"`
		}
		if !decode(w, r, &input) {
			return
		}
		data, err := s.SetCapacity(r.Context(), r.PathValue("id"), input.Capacity)
		respond(w, http.StatusOK, data, err)
	})
	mux.HandleFunc("POST /api/pickup/orders/{id}/complete", func(w http.ResponseWriter, r *http.Request) {
		data, err := s.Complete(r.Context(), r.PathValue("id"))
		respond(w, http.StatusOK, data, err)
	})
	return cors(mux)
}
