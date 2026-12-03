package v1

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"order-service/internal/idempotency"
	"order-service/internal/schema"

	"github.com/edamasop/auth/auth"
)

type orderServiceStub struct{ calls int }

func (s *orderServiceStub) Create(_ context.Context, dto *schema.OrderCreate) (*schema.OrderResponse, error) {
	s.calls++
	return &schema.OrderResponse{ID: 12, CustomerID: dto.CustomerID, OrderNumber: dto.OrderNumber}, nil
}
func (*orderServiceStub) GetByID(context.Context, int64) (*schema.OrderResponse, error) {
	return nil, nil
}
func (*orderServiceStub) Update(context.Context, int64, *schema.OrderUpdate) error { return nil }
func (*orderServiceStub) Delete(context.Context, int64) error                      { return nil }
func (*orderServiceStub) GetAllOrders(context.Context, int, int) ([]schema.OrderResponse, error) {
	return nil, nil
}
func (*orderServiceStub) GetUserOrders(context.Context, int, int, int) ([]schema.OrderResponse, error) {
	return nil, nil
}
func (*orderServiceStub) Cancel(context.Context, int64) error { return nil }

type idempotencyEntry struct {
	status int
	hash   string
	body   []byte
}
type orderIdempotencyStoreStub struct{ entries map[string]idempotencyEntry }

func (s *orderIdempotencyStoreStub) Execute(ctx context.Context, ownerID int64, key, _, _, hash string, action func(context.Context) (int, []byte, error)) (int, []byte, bool, error) {
	entry, ok := s.entries[strconv.FormatInt(ownerID, 10)+":"+key]
	if ok {
		if entry.hash != hash {
			return 0, nil, false, idempotency.ErrKeyConflict
		}
		return entry.status, entry.body, true, nil
	}
	status, body, err := action(ctx)
	if err != nil {
		return 0, nil, false, err
	}
	s.entries[strconv.FormatInt(ownerID, 10)+":"+key] = idempotencyEntry{status: status, hash: hash, body: body}
	return status, body, false, nil
}

func TestCreateIdempotencyKeyReplaysAndRejectsDifferentRequest(t *testing.T) {
	service := &orderServiceStub{}
	store := &orderIdempotencyStoreStub{entries: make(map[string]idempotencyEntry)}
	handler := NewOrderHandler(service, store)
	request := func(number string) *httptest.ResponseRecorder {
		body := `{"order_number":"` + number + `","total_amount":"25.00","currency":"KZT"}`
		r := httptest.NewRequest(http.MethodPost, "/v1/orders", strings.NewReader(body))
		r.Header.Set("Idempotency-Key", "order-once")
		r = r.WithContext(auth.WithClaims(r.Context(), &auth.Claims{UserID: 42, Role: auth.RoleCustomer}))
		w := httptest.NewRecorder()
		handler.Create(w, r)
		return w
	}

	first := request("demo-1")
	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want %d: %s", first.Code, http.StatusCreated, first.Body.String())
	}
	replay := request("demo-1")
	if replay.Code != http.StatusCreated || replay.Header().Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replay = status %d, header %q", replay.Code, replay.Header().Get("Idempotent-Replayed"))
	}
	if service.calls != 1 {
		t.Fatalf("Create calls = %d, want 1", service.calls)
	}
	conflict := request("demo-2")
	if conflict.Code != http.StatusConflict {
		t.Fatalf("different request status = %d, want %d", conflict.Code, http.StatusConflict)
	}
}

func TestCustomerCannotUpdateOrder(t *testing.T) {
	handler := NewOrderHandler(&orderServiceStub{}, nil)
	r := httptest.NewRequest(http.MethodPut, "/v1/orders/12", strings.NewReader(`{}`))
	r = r.WithContext(auth.WithClaims(r.Context(), &auth.Claims{UserID: 42, Role: auth.RoleCustomer}))
	w := httptest.NewRecorder()
	handler.Update(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("customer update status = %d, want %d", w.Code, http.StatusForbidden)
	}
}
