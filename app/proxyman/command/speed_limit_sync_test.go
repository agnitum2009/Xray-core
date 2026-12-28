package command

import (
	"context"
	"errors"
	"testing"

	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/features/inbound"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/transport/internet/stat"
)

type fakeHandler struct {
	proxy proxy.Inbound
}

func (f *fakeHandler) Tag() string                            { return "test" }
func (f *fakeHandler) Start() error                           { return nil }
func (f *fakeHandler) Close() error                           { return nil }
func (f *fakeHandler) ReceiverSettings() *serial.TypedMessage { return nil }
func (f *fakeHandler) ProxySettings() *serial.TypedMessage    { return nil }
func (f *fakeHandler) GetInbound() proxy.Inbound              { return f.proxy }

type fakeProxy struct {
	addUser   func(context.Context, *protocol.MemoryUser) error
	removeErr error
}

func (f *fakeProxy) Network() []net.Network { return []net.Network{net.Network_TCP} }
func (f *fakeProxy) Process(context.Context, net.Network, stat.Connection, routing.Dispatcher) error {
	return nil
}
func (f *fakeProxy) AddUser(ctx context.Context, u *protocol.MemoryUser) error {
	if f.addUser != nil {
		return f.addUser(ctx, u)
	}
	return nil
}
func (f *fakeProxy) RemoveUser(context.Context, string) error             { return f.removeErr }
func (f *fakeProxy) GetUser(context.Context, string) *protocol.MemoryUser { return nil }
func (f *fakeProxy) GetUsers(context.Context) []*protocol.MemoryUser      { return nil }
func (f *fakeProxy) GetUsersCount(context.Context) int64                  { return 0 }

type speedCall struct {
	email string
	up    uint64
	down  uint64
}

func runWithHook(t *testing.T, fn func(*[]speedCall)) {
	t.Helper()
	old := applyUserSpeedLimits
	var calls []speedCall
	applyUserSpeedLimits = func(email string, up, down uint64) {
		calls = append(calls, speedCall{email: email, up: up, down: down})
	}
	t.Cleanup(func() { applyUserSpeedLimits = old })
	fn(&calls)
}

func makeUser(email string, up, down, limit uint64) *protocol.User {
	return &protocol.User{
		Email:          email,
		Account:        serial.ToTypedMessage(&vless.Account{Id: "00000000-0000-0000-0000-000000000001"}),
		UpSpeedLimit:   up,
		DownSpeedLimit: down,
		SpeedLimit:     limit,
	}
}

func TestAddUserSpeedLimitSync(t *testing.T) {
	ctx := context.Background()
	const email = "user@example.com"

	t.Run("fallback down limit", func(t *testing.T) {
		runWithHook(t, func(calls *[]speedCall) {
			h := &fakeHandler{proxy: &fakeProxy{}}
			err := (&AddUserOperation{User: makeUser(email, 10<<20, 0, 5<<20)}).ApplyInbound(ctx, h)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(*calls) != 1 {
				t.Fatalf("calls = %d, want 1", len(*calls))
			}
			want := speedCall{email: email, up: 10 << 20, down: 5 << 20}
			if (*calls)[0] != want {
				t.Fatalf("call = %+v, want %+v", (*calls)[0], want)
			}
		})
	})

	t.Run("explicit down limit", func(t *testing.T) {
		runWithHook(t, func(calls *[]speedCall) {
			h := &fakeHandler{proxy: &fakeProxy{}}
			err := (&AddUserOperation{User: makeUser(email, 3<<20, 7<<20, 5<<20)}).ApplyInbound(ctx, h)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(*calls) != 1 {
				t.Fatalf("calls = %d, want 1", len(*calls))
			}
			want := speedCall{email: email, up: 3 << 20, down: 7 << 20}
			if (*calls)[0] != want {
				t.Fatalf("call = %+v, want %+v", (*calls)[0], want)
			}
		})
	})

	t.Run("add user error skips hook", func(t *testing.T) {
		sentinel := errors.New("add failed")
		runWithHook(t, func(calls *[]speedCall) {
			h := &fakeHandler{proxy: &fakeProxy{addUser: func(context.Context, *protocol.MemoryUser) error { return sentinel }}}
			err := (&AddUserOperation{User: makeUser(email, 10, 20, 0)}).ApplyInbound(ctx, h)
			if !errors.Is(err, sentinel) {
				t.Fatalf("error = %v, want %v", err, sentinel)
			}
			if len(*calls) != 0 {
				t.Fatalf("calls = %d, want 0", len(*calls))
			}
		})
	})

	t.Run("empty email skips hook", func(t *testing.T) {
		runWithHook(t, func(calls *[]speedCall) {
			h := &fakeHandler{proxy: &fakeProxy{}}
			err := (&AddUserOperation{User: makeUser("", 10, 20, 0)}).ApplyInbound(ctx, h)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(*calls) != 0 {
				t.Fatalf("calls = %d, want 0", len(*calls))
			}
		})
	})

	t.Run("remove user skips hook", func(t *testing.T) {
		runWithHook(t, func(calls *[]speedCall) {
			h := &fakeHandler{proxy: &fakeProxy{}}
			if err := (&RemoveUserOperation{Email: email}).ApplyInbound(ctx, h); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(*calls) != 0 {
				t.Fatalf("calls = %d, want 0", len(*calls))
			}
		})
	})
}

var (
	_ inbound.Handler   = (*fakeHandler)(nil)
	_ proxy.GetInbound  = (*fakeHandler)(nil)
	_ proxy.Inbound     = (*fakeProxy)(nil)
	_ proxy.UserManager = (*fakeProxy)(nil)
)
