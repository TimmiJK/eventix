package middleware

import (
	"context"
	"net/http"
	"net/netip"
	"sync"
	"time"

	"github.com/99designs/gqlgen/graphql"
	"github.com/vektah/gqlparser/v2/gqlerror"
)

type clientIPKey struct{}

type PublicLimits struct {
	mu     sync.Mutex
	minute int64
	hits   map[string]int
}

func (l *PublicLimits) allow(ip netip.Addr, action string, maxHits int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	minute := time.Now().Unix() / 60
	if l.hits == nil || l.minute != minute {
		l.minute = minute
		l.hits = make(map[string]int)
	}

	key := ip.Unmap().String() + "/" + action
	count, exists := l.hits[key]
	if (!exists && len(l.hits) >= 50_000) || count >= maxHits {
		return false
	}
	l.hits[key] = count + 1
	return true
}

func (l *PublicLimits) HTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip, err := netip.ParseAddr(r.Header.Get("X-Real-IP"))
		if err != nil {
			http.Error(w, "invalid client address", http.StatusBadRequest)
			return
		}
		if !l.allow(ip, "query", 120) {
			w.Header().Set("Retry-After", "60")
			http.Error(w, "too many requests", http.StatusTooManyRequests)
			return
		}

		ctx := context.WithValue(r.Context(), clientIPKey{}, ip)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (l *PublicLimits) Field(ctx context.Context, next graphql.Resolver) (any, error) {
	field := graphql.GetFieldContext(ctx)
	if field == nil || field.Object != "Mutation" {
		return next(ctx)
	}

	var maxHits int
	switch field.Field.Name {
	case "register":
		maxHits = 5
	case "login":
		maxHits = 10
	case "verifyEmail":
		maxHits = 10
	case "resendVerification":
		maxHits = 5
	default:
		return next(ctx)
	}

	ip, ok := ctx.Value(clientIPKey{}).(netip.Addr)
	if !ok || !l.allow(ip, field.Field.Name, maxHits) {
		return nil, &gqlerror.Error{
			Message:    "Too many requests",
			Extensions: map[string]any{"code": "RESOURCE_EXHAUSTED"},
		}
	}
	return next(ctx)
}
