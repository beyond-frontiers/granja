package connector_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"granja/internal/connector"
)

func TestDispatchConnectorCredentialRedaction(t *testing.T) {
	const secret = "gw_live_7f3a9c"
	credential := connector.ScopedCredential{
		Name:      "MODEL_GATEWAY_TOKEN",
		Scope:     "invocation inv-1 model gateway",
		ExpiresAt: time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC),
		Secret:    secret,
	}
	request := connector.StartRequest{OperationID: "op-1", Credentials: []connector.ScopedCredential{credential}}

	wantString := "credential MODEL_GATEWAY_TOKEN (invocation inv-1 model gateway, expires 2026-12-07T12:00:00Z) [secret redacted]"
	if got := credential.String(); got != wantString {
		t.Fatalf("String() = %q, want %q", got, wantString)
	}
	if got := credential.GoString(); got != wantString {
		t.Fatalf("GoString() = %q, want %q", got, wantString)
	}
	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		for name, value := range map[string]any{"credential": credential, "request": request, "pointer": &request} {
			if out := fmt.Sprintf(format, value); strings.Contains(out, secret) {
				t.Errorf("%s of the %s shows the secret: %s", format, name, out)
			}
		}
	}
	for name, value := range map[string]any{"credential": credential, "request": request} {
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("marshal %s: %v", name, err)
		}
		if strings.Contains(string(encoded), secret) {
			t.Errorf("JSON of the %s shows the secret: %s", name, encoded)
		}
	}
	if credential.Secret != secret {
		t.Fatal("the secret must stay readable by explicit field access")
	}
}

func TestDispatchConnectorManifestSHA256(t *testing.T) {
	cases := map[string]string{
		"":    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		"abc": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
	}
	for manifest, want := range cases {
		if got := connector.ManifestSHA256([]byte(manifest)); got != want {
			t.Errorf("ManifestSHA256(%q) = %q, want %q", manifest, got, want)
		}
	}
}

func TestDispatchConnectorTags(t *testing.T) {
	tags := [][2]string{
		{connector.TagOperationID, "granja.operation_id"},
		{connector.TagRunID, "granja.run_id"},
		{connector.TagInvocationID, "granja.invocation_id"},
	}
	for _, tag := range tags {
		if tag[0] != tag[1] {
			t.Errorf("tag %q, want %q", tag[0], tag[1])
		}
	}
}
