package v1

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/edamasop/auth/auth"

	"order-service/internal/idempotency"
	"order-service/internal/model"
	"order-service/internal/schema"
)

type OrderService interface {
	Create(ctx context.Context, dto *schema.OrderCreate) (*schema.OrderResponse, error)
	GetByID(ctx context.Context, id int64) (*schema.OrderResponse, error)
	Update(ctx context.Context, id int64, dto *schema.OrderUpdate) error
	Delete(ctx context.Context, id int64) error
	GetAllOrders(ctx context.Context, page, size int) ([]schema.OrderResponse, error)
	GetUserOrders(ctx context.Context, userID, page, size int) ([]schema.OrderResponse, error)
	Cancel(ctx context.Context, orderID int64) error
}

type IdempotencyStore interface {
	Execute(ctx context.Context, ownerID int64, key, method, path, requestHash string, action func(context.Context) (int, []byte, error)) (status int, response []byte, replayed bool, err error)
}

type OrderHandler struct {
	service     OrderService
	idempotency IdempotencyStore
}

func NewOrderHandler(service OrderService, idempotency IdempotencyStore) *OrderHandler {
	return &OrderHandler{
		service:     service,
		idempotency: idempotency,
	}
}

func (h *OrderHandler) Create(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return
	}

	var dto schema.OrderCreate
	if err := json.NewDecoder(r.Body).Decode(&dto); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	// Ownership comes from the token, never from the request body.
	dto.CustomerID = claims.UserID
	requestBody, _ := json.Marshal(dto)
	requestHash := fmt.Sprintf("%x", sha256.Sum256(requestBody))

	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if len(key) > 255 {
		http.Error(w, "Idempotency-Key must be at most 255 characters", http.StatusBadRequest)
		return
	}
	if key != "" && h.idempotency != nil {
		status, response, replayed, err := h.idempotency.Execute(r.Context(), claims.UserID, key, http.MethodPost, "/v1/orders", requestHash, func(ctx context.Context) (int, []byte, error) {
			order, err := h.service.Create(ctx, &dto)
			if err != nil {
				return 0, nil, err
			}
			body, err := json.Marshal(order)
			if err != nil {
				return 0, nil, err
			}
			return http.StatusCreated, body, nil
		})
		if errors.Is(err, idempotency.ErrKeyConflict) {
			http.Error(w, "Idempotency-Key was already used with a different request", http.StatusConflict)
			return
		}
		if err != nil {
			http.Error(w, "idempotent order creation failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if replayed {
			w.Header().Set("Idempotent-Replayed", "true")
		}
		w.WriteHeader(status)
		_, _ = w.Write(response)
		return
	}

	order, err := h.service.Create(r.Context(), &dto)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	body, err := json.Marshal(order)
	if err != nil {
		http.Error(w, "failed to encode order", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write(body)
}

func (h *OrderHandler) GetByID(w http.ResponseWriter, r *http.Request) {
	id, err := orderID(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	order, err := h.service.GetByID(r.Context(), id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	if !canAccess(r, order.CustomerID) {
		http.Error(w, "order not found", http.StatusNotFound)
		return
	}

	writeJSON(w, http.StatusOK, order)
}

func (h *OrderHandler) GetAllOrders(w http.ResponseWriter, r *http.Request) {

	if !auth.IsAdmin(r.Context()) {
		http.Error(w, "admin role required", http.StatusForbidden)
		return
	}

	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	size, _ := strconv.Atoi(r.URL.Query().Get("size"))
	if page == 0 || size == 0 {
		page = 1
		size = 20
	}

	orders, err := h.service.GetAllOrders(r.Context(), page, size)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, orders)
}

func (h *OrderHandler) GetUserOrders(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return
	}

	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	size, _ := strconv.Atoi(r.URL.Query().Get("size"))
	if page == 0 || size == 0 {
		page = 1
		size = 20
	}

	orders, err := h.service.GetUserOrders(r.Context(), int(claims.UserID), page, size)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, orders)
}

func (h *OrderHandler) Update(w http.ResponseWriter, r *http.Request) {
	if !auth.IsAdmin(r.Context()) {
		http.Error(w, "admin role required", http.StatusForbidden)
		return
	}
	id, err := orderID(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	current, err := h.service.GetByID(r.Context(), id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	if !canAccess(r, current.CustomerID) {
		http.Error(w, "order not found", http.StatusNotFound)
		return
	}

	var dto schema.OrderUpdate
	if err := json.NewDecoder(r.Body).Decode(&dto); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	err = h.service.Update(r.Context(), id, &dto)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, "OrderHandler successfully updated")
}

func (h *OrderHandler) Cancel(w http.ResponseWriter, r *http.Request) {
	id, err := orderID(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	current, err := h.service.GetByID(r.Context(), id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	if !canAccess(r, current.CustomerID) {
		http.Error(w, "order not found", http.StatusNotFound)
		return
	}

	if err := h.service.Cancel(r.Context(), id); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *OrderHandler) Delete(w http.ResponseWriter, r *http.Request) {
	if !auth.IsAdmin(r.Context()) {
		http.Error(w, "admin role required", http.StatusForbidden)
		return
	}
	id, err := orderID(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	current, err := h.service.GetByID(r.Context(), id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	if !canAccess(r, current.CustomerID) {
		http.Error(w, "order not found", http.StatusNotFound)
		return
	}

	if err := h.service.Delete(r.Context(), id); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func canAccess(r *http.Request, customerID int64) bool {
	claims, ok := auth.ClaimsFromContext(r.Context())
	if !ok {
		return false
	}

	return claims.Role == auth.RoleAdmin || claims.UserID == customerID
}

func orderID(r *http.Request) (int64, error) {
	id := r.PathValue("id")
	if id == "" {
		return 0, errors.New("id is required")
	}

	return strconv.ParseInt(id, 10, 64)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

var _ model.OrderStatus
