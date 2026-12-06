package middleware

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"granja/internal/authority"
	"granja/internal/repository"
)

type principalContextKey struct{}

func AuthenticatedPrincipal(ctx context.Context) (authority.Principal, bool) {
	principal, ok := ctx.Value(principalContextKey{}).(authority.Principal)
	return principal, ok
}

// AuthorityResolver resolves the addressed resource's actual project/profile,
// owner and (for workers) both addressed and independently current attempt.
// It runs after authentication, must have no side effects, and must not trust
// payload ownership/role/current-attempt assertions. Use ErrResourceNotFound for
// absent resources. No production resolver/active-attempt store is installed yet.
type AuthorityResolver func(context.Context, *http.Request, authority.Principal) (authority.Target, error)

// RequireCredential is opt-in and is not registered on existing routes. The
// operation and resolver are trusted server configuration, never payload fields.
// Revocation cannot retroactively cancel effects authorized before its commit.
func RequireCredential(credentials *repository.CredentialRepository, op authority.Operation, resolve AuthorityResolver) (func(http.Handler) http.Handler, error) {
	if credentials == nil || !op.Valid() || resolve == nil {
		return nil, errors.New("credential middleware requires a store, fixed operation and trusted resolver")
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			token, ok := bearerToken(r.Header)
			if !ok {
				authorityError(w, authority.ErrUnauthenticated, op)
				return
			}
			principal, err := credentials.Authenticate(r.Context(), token)
			if err != nil {
				authorityError(w, err, op)
				return
			}
			target, err := resolve(r.Context(), r, *principal)
			if err != nil {
				authorityError(w, err, op)
				return
			}
			principal, err = credentials.Authorize(r.Context(), token, op, target)
			if err != nil {
				authorityError(w, err, op)
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalContextKey{}, *principal)))
		})
	}, nil
}

func bearerToken(header http.Header) (string, bool) {
	var values []string
	for key, entries := range header {
		if strings.EqualFold(key, "Authorization") {
			values = append(values, entries...)
		}
	}
	if len(values) != 1 {
		return "", false
	}
	parts := strings.Split(values[0], " ")
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || parts[1] == "" {
		return "", false
	}
	return parts[1], true
}
func authorityError(w http.ResponseWriter, err error, op authority.Operation) {
	switch {
	case errors.Is(err, authority.ErrUnauthenticated):
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
	case errors.Is(err, authority.ErrForbidden), errors.Is(err, authority.ErrResourceNotFound):
		if op.ReadOnly() {
			http.Error(w, "Not Found", http.StatusNotFound)
		} else {
			http.Error(w, "Forbidden", http.StatusForbidden)
		}
	default:
		http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
	}
}
