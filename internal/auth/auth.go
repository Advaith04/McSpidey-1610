// Package auth is the identity seam. v1 uses trusted headers; a token-based
// implementation can replace FromHeaders without changing the protocol layer.
package auth

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"unicode"
)

// Identity is who the connection claims to be.
type Identity struct {
	UserID   string
	DeviceID string
}

// ErrUnauthenticated is returned when identity cannot be established.
var ErrUnauthenticated = errors.New("auth: no identity")

// FromHeaders reads identity from client-supplied headers. This is trusted
// mode: anyone who can reach the port can impersonate anyone, so it must never
// be exposed publicly. Headers only — query parameters would leak identities
// into access logs and Referer headers.
func FromHeaders(r *http.Request) (Identity, error) {
	user := r.Header.Get("X-User-Id")
	device := r.Header.Get("X-Device-Id")
	if err := validID("user_id", user); err != nil {
		return Identity{}, err
	}
	if err := validID("device_id", device); err != nil {
		return Identity{}, err
	}
	return Identity{UserID: user, DeviceID: device}, nil
}

func validID(field, v string) error {
	switch {
	case v == "":
		return fmt.Errorf("%w: missing %s", ErrUnauthenticated, field)
	case len(v) > 128:
		return fmt.Errorf("%w: %s too long", ErrUnauthenticated, field)
	}
	for _, r := range v {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return fmt.Errorf("%w: %s contains invalid characters", ErrUnauthenticated, field)
		}
	}
	if strings.ContainsAny(v, "/\\") {
		return fmt.Errorf("%w: %s contains invalid characters", ErrUnauthenticated, field)
	}
	return nil
}
