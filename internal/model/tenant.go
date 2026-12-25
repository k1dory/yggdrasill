package model

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxTenant is the length of a tenant in bytes: that of an OpenID Connect sub, and of a file name,
// which it is for the file provider of secrets.
const MaxTenant = 255

// CheckTenant says whether t may be a tenant. It comes from an identity provider as often as from an
// operator, so most of what providers issue is one: "auth0|abc", a hash in hex, a mail address. The
// error does not repeat t.
func CheckTenant(t string) error {
	switch {
	case t == "":
		return errors.New("the tenant is empty")
	case len(t) > MaxTenant:
		return fmt.Errorf("the tenant is %d bytes long, %d at most", len(t), MaxTenant)
	case !utf8.ValidString(t) || strings.ContainsRune(t, utf8.RuneError) || strings.ContainsFunc(t, func(r rune) bool { return !unicode.IsPrint(r) }):
		return errors.New("the tenant has characters that cannot be printed")
	case strings.TrimSpace(t) != t:
		return errors.New("the tenant begins or ends with a space")
	case strings.Contains(t, "/") || t == "." || t == ".." || t == "-": // "-" is the shared scope in paths
		return errors.New(`the tenant has a "/", or is ".", ".." or "-"`)
	}
	return nil
}
