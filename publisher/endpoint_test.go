package publisher

import (
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/internal/storetest"
	"github.com/shutthegoatup/herald/webhooks"
)

func TestCreateEndpoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	e, secret, err := c.CreateEndpoint(ctx, "acme", EndpointInput{
		URL:         "https://example.com/hook",
		Description: "billing",
		EventTypes:  []EventType{"invoice.paid", "invoice.created", "invoice.paid"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if e.State != EndpointEnabled || e.Tenant != "acme" || e.Description != "billing" {
		t.Errorf("endpoint = %+v", e)
	}
	if want := []EventType{"invoice.created", "invoice.paid"}; !slices.Equal(e.EventTypes, want) {
		t.Errorf("event types = %v, want %v", e.EventTypes, want)
	}
	if now := clock.Now(); !e.CreatedAt.Equal(now) || !e.StateChangedAt.Equal(now) {
		t.Errorf("times = %v, %v, want %v", e.CreatedAt, e.StateChangedAt, now)
	}
	if !strings.HasPrefix(secret, "whsec_") {
		t.Errorf("secret = %q, want a whsec_ secret", secret)
	}
	if _, err := webhooks.Sign("msg_1", time.Now(), nil, []string{secret}); err != nil {
		t.Errorf("the secret doesn't sign: %v", err)
	}
	if got := live(t, c, e); !slices.Equal(got, []string{secret}) {
		t.Errorf("live secrets = %v, want the new one", got)
	}
	var stored string
	if err := storetest.Pool(t).QueryRow(ctx, "SELECT sealed FROM "+c.Schema()+".endpoint_secret").Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(stored, secret) || !strings.HasPrefix(stored, sealedPrefix(SecretOwner{Tenant: "acme", Endpoint: e.ID})) {
		t.Errorf("stored %q, want it sealed", stored)
	}
	got, err := c.GetEndpoint(ctx, "acme", e.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !equalEndpoints(got, e) {
		t.Errorf("GetEndpoint = %+v, want %+v", got, e)
	}
}

func equalEndpoints(a, b Endpoint) bool {
	return a.ID == b.ID && a.Tenant == b.Tenant && a.URL == b.URL && a.Description == b.Description &&
		slices.Equal(a.EventTypes, b.EventTypes) && a.State == b.State &&
		a.StateChangedAt.Equal(b.StateChangedAt) && a.CreatedAt.Equal(b.CreatedAt) && a.UpdatedAt.Equal(b.UpdatedAt)
}

func TestCreateEndpointRejectsInput(t *testing.T) {
	t.Parallel()
	refused := errors.New("no chat webhooks")
	c, _ := newClient(t, Config{Hooks: Hooks{ValidateURL: func(u *url.URL) error {
		if u.Hostname() == "chat.example" {
			return refused
		}
		return nil
	}}})
	ok := EndpointInput{URL: "https://example.com/hook", EventTypes: []EventType{AllEvents}}
	with := func(f func(*EndpointInput)) EndpointInput {
		in := ok
		f(&in)
		return in
	}
	tests := []struct {
		name   string
		tenant herald.Tenant
		in     EndpointInput
		want   error
	}{
		{"empty tenant", "", ok, herald.ErrInvalidTenant},
		{"long tenant", herald.Tenant(strings.Repeat("t", 256)), ok, herald.ErrInvalidTenant},
		{"invalid UTF-8 tenant", "\xff", ok, herald.ErrInvalidTenant},
		{"NUL in tenant", "a\x00b", ok, herald.ErrInvalidTenant},
		{"http", "t", with(func(in *EndpointInput) { in.URL = "http://example.com/hook" }), ErrInvalidURL},
		{"relative", "t", with(func(in *EndpointInput) { in.URL = "/hook" }), ErrInvalidURL},
		{"unparsable", "t", with(func(in *EndpointInput) { in.URL = "https://exa mple.com" }), ErrInvalidURL},
		{"long URL", "t", with(func(in *EndpointInput) { in.URL = "https://example.com/" + strings.Repeat("a", 2048) }), ErrInvalidURL},
		{"hook refuses", "t", with(func(in *EndpointInput) { in.URL = "https://chat.example/x" }), refused},
		{"long description", "t", with(func(in *EndpointInput) { in.Description = strings.Repeat("d", 1025) }), ErrInvalidDescription},
		{"invalid UTF-8 description", "t", with(func(in *EndpointInput) { in.Description = "\xff" }), ErrInvalidDescription},
		{"NUL in description", "t", with(func(in *EndpointInput) { in.Description = "x\x00y" }), ErrInvalidDescription},
		{"no host name", "t", with(func(in *EndpointInput) { in.URL = "https://:443/x" }), ErrInvalidURL},
		{"credentials", "t", with(func(in *EndpointInput) { in.URL = "https://user:pw@example.com/x" }), ErrInvalidURL},
		{"no event types", "t", with(func(in *EndpointInput) { in.EventTypes = nil }), ErrInvalidEventTypes},
		{"all and others", "t", with(func(in *EndpointInput) { in.EventTypes = []EventType{AllEvents, "a"} }), ErrInvalidEventTypes},
		{"empty event type", "t", with(func(in *EndpointInput) { in.EventTypes = []EventType{""} }), ErrInvalidEventTypes},
		{"space in event type", "t", with(func(in *EndpointInput) { in.EventTypes = []EventType{"a b"} }), ErrInvalidEventTypes},
		{"wildcard in a name", "t", with(func(in *EndpointInput) { in.EventTypes = []EventType{"invoice.*"} }), ErrInvalidEventTypes},
		{"too many event types", "t", with(func(in *EndpointInput) { in.EventTypes = make([]EventType, 101) }), ErrInvalidEventTypes},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := c.CreateEndpoint(t.Context(), tt.tenant, tt.in)
			if !errors.Is(err, tt.want) {
				t.Errorf("err = %v, want %v", err, tt.want)
			}
		})
	}
	if _, err := c.UpdateEndpoint(t.Context(), "t", EndpointID{}, with(func(in *EndpointInput) { in.URL = "ftp://x" })); !errors.Is(err, ErrInvalidURL) {
		t.Errorf("UpdateEndpoint with an ftp URL: err = %v, want ErrInvalidURL", err)
	}
}

func TestSenderOptionsDecideURLs(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{Sender: webhooks.NewSender(webhooks.Options{AllowHTTP: true})})
	if _, _, err := c.CreateEndpoint(t.Context(), "t", EndpointInput{URL: "http://localhost:8080/hook", EventTypes: []EventType{"a"}}); err != nil {
		t.Errorf("http with AllowHTTP: %v", err)
	}
}

func TestSealerFailure(t *testing.T) {
	t.Parallel()
	broken := errors.New("key ring unavailable")
	c, _ := newClient(t, Config{Sealer: testSealer{failSeal: broken}})
	if _, _, err := c.CreateEndpoint(t.Context(), "t", EndpointInput{URL: "https://example.com", EventTypes: []EventType{"a"}}); !errors.Is(err, broken) {
		t.Errorf("err = %v, want the sealer's", err)
	}
	works, _ := newClient(t, Config{})
	e, first := create(t, works, "t")
	failing, err := New(storetest.Pool(t), Config{Schema: works.Schema(), Sealer: testSealer{failSeal: broken}, Queue: works.queue})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := failing.RotateSecret(t.Context(), "t", e.ID); !errors.Is(err, broken) {
		t.Errorf("RotateSecret: err = %v, want the sealer's", err)
	}
	if got := live(t, works, e); !slices.Equal(got, []string{first}) {
		t.Errorf("live = %v after a failed rotation, want the secret unchanged", got)
	}
	if got, err := c.ListEndpoints(t.Context(), "t", EndpointQuery{}); err != nil || len(got) != 0 {
		t.Errorf("endpoints = %v, %v; want none created", got, err)
	}
}

func TestTenantsAreApart(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	theirs, _ := create(t, c, "theirs")
	in := EndpointInput{URL: "https://example.com/mine", EventTypes: []EventType{AllEvents}}
	for _, tenant := range []herald.Tenant{"", "\xff", "a\x00"} {
		if _, err := c.GetEndpoint(ctx, tenant, theirs.ID); !errors.Is(err, herald.ErrNotFound) {
			t.Errorf("GetEndpoint as %q: err = %v, want ErrNotFound", tenant, err)
		}
		if _, err := c.RotateSecret(ctx, tenant, theirs.ID); !errors.Is(err, herald.ErrNotFound) {
			t.Errorf("RotateSecret as %q: err = %v, want ErrNotFound", tenant, err)
		}
		if _, err := c.ListEndpoints(ctx, tenant, EndpointQuery{}); !errors.Is(err, herald.ErrInvalidTenant) {
			t.Errorf("ListEndpoints as %q: err = %v, want ErrInvalidTenant", tenant, err)
		}
	}
	for _, id := range []EndpointID{theirs.ID, {}} {
		if _, err := c.GetEndpoint(ctx, "mine", id); !errors.Is(err, herald.ErrNotFound) {
			t.Errorf("GetEndpoint: err = %v", err)
		}
		if _, err := c.UpdateEndpoint(ctx, "mine", id, in); !errors.Is(err, herald.ErrNotFound) {
			t.Errorf("UpdateEndpoint: err = %v", err)
		}
		if _, err := c.DisableEndpoint(ctx, "mine", id); !errors.Is(err, herald.ErrNotFound) {
			t.Errorf("DisableEndpoint: err = %v", err)
		}
		if _, err := c.EnableEndpoint(ctx, "mine", id); !errors.Is(err, herald.ErrNotFound) {
			t.Errorf("EnableEndpoint: err = %v", err)
		}
		if _, err := c.RotateSecret(ctx, "mine", id); !errors.Is(err, herald.ErrNotFound) {
			t.Errorf("RotateSecret: err = %v", err)
		}
		if err := c.DeleteEndpoint(ctx, "mine", id); !errors.Is(err, herald.ErrNotFound) {
			t.Errorf("DeleteEndpoint: err = %v", err)
		}
	}
	if got, err := c.ListEndpoints(ctx, "mine", EndpointQuery{}); err != nil || len(got) != 0 {
		t.Errorf("ListEndpoints = %v, %v; want none", got, err)
	}
	got, err := c.GetEndpoint(ctx, "theirs", theirs.ID)
	if err != nil || !equalEndpoints(got, theirs) || len(live(t, c, theirs)) != 1 {
		t.Errorf("their endpoint changed: %+v, %v", got, err)
	}
}

func TestListEndpoints(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	var want []EndpointID
	for range 5 {
		e, _ := create(t, c, "t")
		want = append(want, e.ID)
	}
	create(t, c, "other")
	var got []EndpointID
	var after EndpointID
	for {
		page, err := c.ListEndpoints(ctx, "t", EndpointQuery{After: after, Limit: 2})
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		for _, e := range page {
			got = append(got, e.ID)
		}
		after = page[len(page)-1].ID
	}
	if !slices.Equal(got, want) {
		t.Errorf("listed %v, want %v", got, want)
	}
	for _, limit := range []int{-1, 501} {
		if _, err := c.ListEndpoints(ctx, "t", EndpointQuery{Limit: limit}); !errors.Is(err, herald.ErrInvalidLimit) {
			t.Errorf("limit %d: err = %v", limit, err)
		}
	}
}

func TestUpdateEndpoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	e, secret := create(t, c, "t", "a")
	if _, err := c.DisableEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)
	got, err := c.UpdateEndpoint(ctx, "t", e.ID, EndpointInput{URL: "https://example.org/new", Description: "new", EventTypes: []EventType{"b"}})
	if err != nil {
		t.Fatal(err)
	}
	if got.URL != "https://example.org/new" || got.Description != "new" || !slices.Equal(got.EventTypes, []EventType{"b"}) {
		t.Errorf("updated = %+v", got)
	}
	if got.State != EndpointDisabled || !got.UpdatedAt.Equal(clock.Now()) || !got.CreatedAt.Equal(e.CreatedAt) {
		t.Errorf("state or times = %+v", got)
	}
	if !slices.Equal(live(t, c, e), []string{secret}) {
		t.Error("the secret changed")
	}
}

func TestDisableAndEnable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock := newClient(t, Config{})
	e, _ := create(t, c, "t")

	clock.Advance(time.Minute)
	disabledAt := clock.Now()
	got, err := c.DisableEndpoint(ctx, "t", e.ID)
	if err != nil || got.State != EndpointDisabled || !got.StateChangedAt.Equal(disabledAt) {
		t.Fatalf("disabled = %+v, %v", got, err)
	}
	clock.Advance(time.Minute)
	if got, err = c.DisableEndpoint(ctx, "t", e.ID); err != nil || !got.StateChangedAt.Equal(disabledAt) {
		t.Errorf("disabling again moved the time: %+v, %v", got, err)
	}

	clock.Advance(time.Minute)
	if got, err = c.EnableEndpoint(ctx, "t", e.ID); err != nil || got.State != EndpointEnabled || !got.StateChangedAt.Equal(clock.Now()) {
		t.Errorf("enabled = %+v, %v", got, err)
	}
	enabledAt := clock.Now()
	clock.Advance(time.Minute)
	if got, err = c.EnableEndpoint(ctx, "t", e.ID); err != nil || !got.StateChangedAt.Equal(enabledAt) {
		t.Errorf("enabling again moved the time: %+v, %v", got, err)
	}

	for _, state := range []EndpointState{EndpointGone, EndpointFailed} {
		if _, err := storetest.Pool(t).Exec(ctx, "UPDATE "+c.Schema()+".endpoint SET state = $1", string(state)); err != nil {
			t.Fatal(err)
		}
		if got, err = c.DisableEndpoint(ctx, "t", e.ID); err != nil || got.State != state {
			t.Errorf("disabling a %s endpoint: %+v, %v; want it kept %s", state, got, err, state)
		}
		if got, err = c.EnableEndpoint(ctx, "t", e.ID); err != nil || got.State != EndpointEnabled {
			t.Errorf("enabling a %s endpoint: %+v, %v", state, got, err)
		}
	}
}

func TestDeleteEndpoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	e, _ := create(t, c, "t")
	if _, err := c.RotateSecret(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteEndpoint(ctx, "t", e.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetEndpoint(ctx, "t", e.ID); !errors.Is(err, herald.ErrNotFound) {
		t.Errorf("GetEndpoint after delete: err = %v", err)
	}
	var secrets int
	if err := storetest.Pool(t).QueryRow(ctx, "SELECT count(*) FROM "+c.Schema()+".endpoint_secret").Scan(&secrets); err != nil || secrets != 0 {
		t.Errorf("%d secrets left, %v", secrets, err)
	}
	if err := c.DeleteEndpoint(ctx, "t", e.ID); !errors.Is(err, herald.ErrNotFound) {
		t.Errorf("deleting twice: err = %v", err)
	}
}

func TestWithCommitsWithTheCaller(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, _ := newClient(t, Config{})
	tx, err := storetest.Pool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	e, _ := create(t, c.With(tx), "t")
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetEndpoint(ctx, "t", e.ID); !errors.Is(err, herald.ErrNotFound) {
		t.Errorf("an endpoint created in a rolled-back transaction: err = %v", err)
	}
}

func TestEndpointIDText(t *testing.T) {
	t.Parallel()
	c, _ := newClient(t, Config{})
	e, _ := create(t, c, "t")
	b, err := json.Marshal(e.ID)
	if err != nil {
		t.Fatal(err)
	}
	var back EndpointID
	if err := json.Unmarshal(b, &back); err != nil || back != e.ID {
		t.Errorf("round trip through %s = %v, %v", b, back, err)
	}
	if parsed, err := ParseEndpointID(e.ID.String()); err != nil || parsed != e.ID {
		t.Errorf("ParseEndpointID = %v, %v", parsed, err)
	}
	if _, err := ParseEndpointID("nope"); !errors.Is(err, herald.ErrInvalidID) {
		t.Errorf("ParseEndpointID(nope): err = %v, want ErrInvalidID", err)
	}
	if err := json.Unmarshal([]byte(`"nope"`), &back); !errors.Is(err, herald.ErrInvalidID) {
		t.Errorf("unmarshalling nope: err = %v, want ErrInvalidID", err)
	}
}
