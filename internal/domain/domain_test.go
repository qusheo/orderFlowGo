package domain

import "testing"

func TestValidation(t *testing.T) {
	id := NewID()
	if !ValidID(id) || ValidID("bad") || ValidID("00000000-0000-0000-0000-00000000000z") {
		t.Fatal("UUID validation")
	}
	p := Product{Name: "Book", PriceCents: 100, Quantity: 5}
	if ValidateProduct(p) != nil {
		t.Fatal("valid product")
	}
	for _, p := range []Product{{}, {Name: "x", PriceCents: -1}, {Name: "x", PriceCents: 10, Quantity: -1}} {
		if ValidateProduct(p) == nil {
			t.Fatal("invalid product accepted")
		}
	}
	item := Item{ProductID: id, Quantity: 1}
	for _, items := range [][]Item{nil, {{ProductID: id, Quantity: 0}}, {{ProductID: "bad", Quantity: 1}}, {item, item}} {
		if ValidateItems(items) == nil {
			t.Fatal("invalid items accepted")
		}
	}
	if ValidateItems([]Item{item}) != nil {
		t.Fatal("valid items rejected")
	}
	for _, kind := range []string{OrderCreated, OrderCancelled, ProductReserved, ProductReservationFailed} {
		e := NewEvent(kind, id, []Item{item}, "")
		if ValidateEvent(e) != nil {
			t.Fatal(kind)
		}
	}
	if ValidateEvent(NewEvent("unknown", id, nil, "")) == nil || ValidateEvent(Event{}) == nil {
		t.Fatal("invalid event accepted")
	}
}
