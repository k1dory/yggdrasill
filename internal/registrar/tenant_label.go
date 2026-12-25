package registrar

import (
	"crypto/sha256"
	"encoding/base32"
	"regexp"

	"k8s.io/apimachinery/pkg/util/validation"
)

var hashedTenantRe = regexp.MustCompile(`^h-[0-9a-v]{52}$`)

// TenantLabel is what the pods and volumes of a tenant are labelled with: the tenant itself where
// Kubernetes takes it, else "h-" and the whole SHA-256 of it. A tenant of that very form is hashed
// too, so no tenant has another's label. The label is not a source of the tenant: Bootstrap takes
// that from the sandbox.
func TenantLabel(tenant string) string {
	if len(validation.IsValidLabelValue(tenant)) == 0 && !hashedTenantRe.MatchString(tenant) {
		return tenant
	}
	sum := sha256.Sum256([]byte(tenant))
	return "h-" + labelEncoding.EncodeToString(sum[:])
}

var labelEncoding = base32.NewEncoding("0123456789abcdefghijklmnopqrstuv").WithPadding(base32.NoPadding)
