package kube

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"strings"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metavalidation "k8s.io/apimachinery/pkg/apis/meta/v1/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"agent-sandbox/internal/ca"
	"agent-sandbox/internal/identity"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/registrar"
	"agent-sandbox/internal/store"
)

// labelsChecked is a client that refuses invalid names and labels, as the API server does, and says
// that every token is of the pod it names.
func labelsChecked() *fake.Clientset {
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "*", func(a k8stesting.Action) (bool, runtime.Object, error) {
		obj := a.(k8stesting.CreateAction).GetObject()
		if tr, ok := obj.(*authv1.TokenReview); ok {
			tr = tr.DeepCopy()
			tr.Status.Authenticated = true
			tr.Status.User.Extra = map[string]authv1.ExtraValue{extraPodName: {tr.Spec.Token}}
			return true, tr, nil
		}
		m := obj.(metav1.Object)
		errs := metavalidation.ValidateLabels(m.GetLabels(), field.NewPath("metadata", "labels"))
		for _, msg := range validation.IsDNS1123Subdomain(m.GetName()) {
			errs = append(errs, field.Invalid(field.NewPath("metadata", "name"), m.GetName(), msg))
		}
		return len(errs) > 0, nil, errs.ToAggregate()
	})
	return client
}

func TestAPodOfAnyTenantStartsAndIsKnown(t *testing.T) {
	long := strings.Repeat("a", 70)
	hashed := registrar.TenantLabel(long)
	seen := map[string]string{}
	for i, c := range []struct {
		name, tenant string
		asIs         bool
	}{
		{"short", "acme", true},
		{"uuid", "0d8f4c1e-6f5b-4c55-9c86-0f1a2b3c4d5e", true},
		{"63", strings.Repeat("a", 63), true},
		{"64", strings.Repeat("a", 64), false},
		{"sha256 in hex", strings.Repeat("a1", 32), false},
		{"with a bar", "auth0|abc", false},
		{"cyrillic", "компания", false},
		{"mail", "me@example.com", false},
		{"ends with a dash", "acme-", false},
		{"one beginning, one", long + "1", false},
		{"one beginning, two", long + "2", false},
		{"long", long, false},
		{"named as the label of another", hashed, false},
		{"longest", strings.Repeat("я", 127), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := t.Context()
			label := registrar.TenantLabel(c.tenant)
			if errs := validation.IsValidLabelValue(label); len(errs) > 0 || (label == c.tenant) != c.asIs || label != registrar.TenantLabel(c.tenant) {
				t.Fatalf("label %q: %v", label, errs)
			}
			if other, ok := seen[label]; ok {
				t.Fatalf("%q has the label of %q", c.tenant, other)
			}
			seen[label] = c.tenant

			client, st := labelsChecked(), store.NewMemory()
			sb := &model.Sandbox{ID: "sb_00000000000" + string(rune('a'+i)), Name: "p", Slug: "dev", Owner: "o", Tenant: c.tenant, Status: model.StatusWaking, CreatedAt: time.Now()}
			if err := st.CreateSandbox(ctx, sb); err != nil {
				t.Fatal(err)
			}
			rt := &Runtime{Client: client, Cfg: PodConfig{Namespace: "agents", Image: "agent", NetworkAttachment: "vlan"}}
			if err := rt.EnsureVolume(ctx, sb); err != nil {
				t.Fatal(err)
			}
			pod, err := rt.CreatePod(ctx, sb)
			if err != nil {
				t.Fatal(err)
			}
			if got := bootstrapped(t, client, st, pod); got == nil || got.Tenant != c.tenant || got.SandboxID != sb.ID {
				t.Fatalf("known as %+v", got)
			}
		})
	}
}

// bootstrapped is the identity in the certificate the pod gets, nil when it is refused.
func bootstrapped(t *testing.T, client *fake.Clientset, st store.Store, pod string) *identity.Identity {
	t.Helper()
	authority, err := ca.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	reg := &registrar.Registrar{CA: authority, Store: st, TTL: time.Hour, Resolver: &Resolver{Client: client, Namespace: "agents"}}
	_, csr, err := ca.NewCSR(pod)
	if err != nil {
		t.Fatal(err)
	}
	res, err := reg.Bootstrap(t.Context(), pod, registrar.BootstrapRequest{CSR: string(csr)})
	if err != nil {
		t.Log(err)
		return nil
	}
	block, _ := pem.Decode([]byte(res.Cert))
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	id, err := identity.FromCert(cert)
	if err != nil || res.Tenant != id.Tenant {
		t.Fatalf("%+v %+v %v", res, id, err)
	}
	return id
}

// The tenant is the sandbox's. A pod labelled with another one, in either form, gets no identity;
// one that an earlier release labelled does.
func TestTheLabelOfAPodDoesNotNameItsTenant(t *testing.T) {
	long, other := strings.Repeat("a1", 32), strings.Repeat("b2", 32)
	for _, c := range []struct {
		name, tenant, label string
		known               bool
	}{
		{"an earlier release", "acme", "acme", true},
		{"another tenant", "acme", "bob", false},
		{"the hash of another", long, registrar.TenantLabel(other), false},
		{"cut short", long, long[:63], false},
		{"none", long, "", false},
		{"its own hash", long, registrar.TenantLabel(long), true},
	} {
		t.Run(c.name, func(t *testing.T) {
			client, st := labelsChecked(), store.NewMemory()
			sb := &model.Sandbox{ID: "sb_1", Name: "p", Slug: "dev", Owner: "o", Tenant: c.tenant, Status: model.StatusWaking, CreatedAt: time.Now()}
			if err := st.CreateSandbox(t.Context(), sb); err != nil {
				t.Fatal(err)
			}
			rt := &Runtime{Client: client, Cfg: PodConfig{Namespace: "agents", Image: "agent", NetworkAttachment: "vlan"}}
			name, err := rt.CreatePod(t.Context(), sb)
			if err != nil {
				t.Fatal(err)
			}
			pod, err := client.CoreV1().Pods("agents").Get(context.Background(), name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			pod.Labels[LabelTenant] = c.label
			if _, err := client.CoreV1().Pods("agents").Update(context.Background(), pod, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			got := bootstrapped(t, client, st, name)
			if (got != nil) != c.known || got != nil && got.Tenant != c.tenant {
				t.Fatalf("known as %+v", got)
			}
		})
	}
}
