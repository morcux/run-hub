package hub

import "testing"

func TestRegistryRegisterRejectsDuplicate(t *testing.T) {
	r := NewRegistry()

	if err := r.Register(NewConnection("w1", nil)); err != nil {
		t.Fatalf("first register failed: %v", err)
	}
	if err := r.Register(NewConnection("w1", nil)); err == nil {
		t.Error("duplicate clientID must be rejected")
	}

	r.Unregister("w1")
	if err := r.Register(NewConnection("w1", nil)); err != nil {
		t.Errorf("register after unregister failed: %v", err)
	}
}

func TestRegistryGetAndList(t *testing.T) {
	r := NewRegistry()
	r.Register(NewConnection("w1", nil))
	r.Register(NewConnection("w2", nil))

	if _, ok := r.GetConnection("w1"); !ok {
		t.Error("w1 not found")
	}
	if _, ok := r.GetConnection("nope"); ok {
		t.Error("unknown client must not be found")
	}

	list := r.List()
	if len(list) != 2 {
		t.Fatalf("List() = %d workers, want 2", len(list))
	}
	for _, w := range list {
		if w.ConnectedAt.IsZero() || w.LastSeen.IsZero() {
			t.Errorf("worker %s missing timestamps: %+v", w.ClientID, w)
		}
	}
}
