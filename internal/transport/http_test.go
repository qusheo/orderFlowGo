package transport

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"orderflow/internal/domain"
	"orderflow/internal/order"
	"orderflow/internal/product"
)

type productRepo struct {
	product.Repository
	p domain.Product
}

func (r productRepo) Create(_ context.Context, p domain.Product) (domain.Product, error) {
	return p, nil
}
func (r productRepo) Get(context.Context, string) (domain.Product, error) { return r.p, nil }
func (r productRepo) List(context.Context) ([]domain.Product, error) {
	return []domain.Product{r.p}, nil
}
func (r productRepo) Update(_ context.Context, id string, p domain.Product) (domain.Product, error) {
	p.ID = id
	return p, nil
}
func (r productRepo) SetStock(_ context.Context, _ string, n int) (domain.Product, error) {
	p := r.p
	p.Quantity = n
	return p, nil
}
func (r productRepo) Delete(context.Context, string) error { return nil }

type orderRepo struct {
	order.Repository
	o domain.Order
}

func (r orderRepo) Create(_ context.Context, o domain.Order, _ domain.Event) (domain.Order, error) {
	return o, nil
}
func (r orderRepo) Get(context.Context, string) (domain.Order, error) { return r.o, nil }
func (r orderRepo) List(context.Context) ([]domain.Order, error)      { return []domain.Order{r.o}, nil }
func (r orderRepo) Cancel(context.Context, string, domain.Event) (domain.Order, error) {
	o := r.o
	o.Status = domain.Cancelled
	return o, nil
}

type availableProducts struct{ p domain.Product }

type availablePickups struct{}

func (availablePickups) CheckSlotAvailability(context.Context, string) error { return nil }
func (availablePickups) CancelReservation(context.Context, string) error     { return nil }

func (r availableProducts) CheckAvailability(context.Context, []domain.Item) ([]domain.Product, error) {
	return []domain.Product{r.p}, nil
}
func request(t *testing.T, h http.Handler, method, path, body string, want int) {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
	if w.Code != want {
		t.Fatalf("%s %s: %d != %d, %s", method, path, w.Code, want, w.Body.String())
	}
}
func TestProductRoutes(t *testing.T) {
	id := domain.NewID()
	p := domain.Product{ID: id, Name: "Book", Quantity: 5, PriceCents: 100}
	h := ProductRoutes(product.New(productRepo{p: p}, nil))
	base := "/api/products"
	path := base + "/" + id
	request(t, h, "GET", "/health", "", 200)
	request(t, h, "OPTIONS", base, "", 204)
	request(t, h, "GET", base, "", 200)
	request(t, h, "GET", path, "", 200)
	request(t, h, "GET", base+"/bad", "", 400)
	request(t, h, "POST", base, `{"name":"Book","price_cents":100,"quantity":5}`, 201)
	request(t, h, "POST", base, `{"unknown":1}`, 400)
	request(t, h, "POST", base, `{} {}`, 400)
	request(t, h, "PUT", path, `{"name":"New","price_cents":200}`, 200)
	request(t, h, "PUT", path, `bad`, 400)
	request(t, h, "PATCH", path+"/stock", `{"quantity":0}`, 200)
	request(t, h, "PATCH", path+"/stock", `{}`, 400)
	request(t, h, "PATCH", path+"/stock", `bad`, 400)
	request(t, h, "DELETE", path, "", 204)
}
func TestOrderRoutes(t *testing.T) {
	id := domain.NewID()
	p := domain.Product{ID: id, Name: "Book", Quantity: 5, PriceCents: 100}
	o := domain.Order{ID: domain.NewID(), Status: domain.Confirmed}
	h := OrderRoutes(order.New(orderRepo{o: o}, availableProducts{p: p}, availablePickups{}))
	base := "/api/orders"
	path := base + "/" + o.ID
	request(t, h, "GET", base, "", 200)
	request(t, h, "GET", path, "", 200)
	request(t, h, "POST", base, `{"customer_name":"Alice","pickup_slot_id":"`+domain.NewID()+`","items":[{"product_id":"`+id+`","quantity":2}]}`, 202)
	request(t, h, "POST", base, `bad`, 400)
	request(t, h, "POST", path+"/cancel", "", 200)
}
func TestErrors(t *testing.T) {
	for _, c := range []struct {
		err  error
		code int
	}{{domain.ErrInvalid, 400}, {domain.ErrNotFound, 404}, {domain.ErrUnavailable, 409}, {domain.ErrConflict, 409}, {domain.ErrUpstream, 503}, {errors.New("db"), 500}} {
		if code, _ := errorStatus(c.err); code != c.code {
			t.Fatal(code, c.code)
		}
	}
}
