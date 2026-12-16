package piworker

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The pinned worker toolchain (TASK-009 D1, D2).
const pinnedNodeVersion = "v22.24.0"

var (
	pinnedDependencies = map[string]string{
		"@earendil-works/pi-durable": "1.10.0",
		"@earendil-works/pi-ai":      "1.10.0",
		"@earendil-works/chord":      "1.10.0",
	}
	pinnedDevDependencies = map[string]string{
		"typescript":  "5.9.3",
		"@types/node": "22.20.8",
	}
)

// providerCredentialVariables are the credential variables pi-ai 1.10.0 reads
// (dist/env-api-keys.js) plus GOOGLE_API_KEY and COHERE_API_KEY, which other
// provider SDKs read. Under GRANJA_REQUIRE_WORKER=1 (the loop and gate, where
// env.sh unsets them) no_provider_credentials checks the test process has none.
var providerCredentialVariables = []string{
	"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_OAUTH_TOKEN", "ANTHROPIC_IDENTITY_TOKEN_FILE",
	"OPENAI_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY", "GOOGLE_CLOUD_API_KEY", "GOOGLE_APPLICATION_CREDENTIALS",
	"COPILOT_GITHUB_TOKEN", "ANT_LING_API_KEY", "NVIDIA_API_KEY", "DEEPSEEK_API_KEY", "GROQ_API_KEY",
	"CEREBRAS_API_KEY", "XAI_API_KEY", "TYPESAFE_API_KEY", "RADIUS_API_KEY", "OPENROUTER_API_KEY",
	"AI_GATEWAY_API_KEY", "ZAI_API_KEY", "ZAI_CODING_CN_API_KEY", "MISTRAL_API_KEY", "MINIMAX_API_KEY",
	"MINIMAX_CN_API_KEY", "MOONSHOT_API_KEY", "HF_TOKEN", "FIREWORKS_API_KEY", "TOGETHER_API_KEY",
	"BASETEN_API_KEY", "OPENCODE_API_KEY", "KIMI_API_KEY", "META_API_KEY", "CLOUDFLARE_API_KEY",
	"XIAOMI_API_KEY", "XIAOMI_TOKEN_PLAN_CN_API_KEY", "XIAOMI_TOKEN_PLAN_AMS_API_KEY", "XIAOMI_TOKEN_PLAN_SGP_API_KEY",
	"COHERE_API_KEY",
}

// providerCredentialPrefixes cover the AWS (Bedrock), Azure OpenAI and Qwen
// Token Plan families.
var providerCredentialPrefixes = []string{"AWS_", "AZURE_OPENAI", "QWEN_TOKEN_PLAN_"}

// allowedInstallScripts are the only lifecycle install scripts the installed
// tree may carry. None of them runs: worker/.npmrc sets ignore-scripts=true and
// the only install form is npm ci --ignore-scripts.
//   - protobufjs 7.6.6 (via @google/genai, via pi-ai): its postinstall
//     (scripts/postinstall.js) only prints a warning when the parent package
//     names protobufjs with another version scheme; nothing depends on it.
var allowedInstallScripts = map[string]installScript{
	"node_modules/protobufjs": {version: "7.6.6", hook: "postinstall", command: "node scripts/postinstall"},
}

type installScript struct{ version, hook, command string }

const registryHost = "registry.npmjs.org"

var exactVersion = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`)

var workerDir = filepath.Join("..", "..", "worker")

type lockfile struct {
	LockfileVersion int                  `json:"lockfileVersion"`
	Packages        map[string]lockEntry `json:"packages"`
}

type lockEntry struct {
	Version          string `json:"version"`
	Resolved         string `json:"resolved"`
	Integrity        string `json:"integrity"`
	HasInstallScript bool   `json:"hasInstallScript"`
}

type packageManifest struct {
	Version         string            `json:"version"`
	Dependencies    map[string]string `json:"dependencies"`
	DevDependencies map[string]string `json:"devDependencies"`
	Scripts         map[string]string `json:"scripts"`
}

func TestPiDurableToolchain(t *testing.T) {
	requireWorkerToolchain(t)

	t.Run("node version", func(t *testing.T) {
		nodeVersionFile := strings.TrimSpace(string(readWorkerFile(t, ".node-version")))
		if "v"+nodeVersionFile != pinnedNodeVersion {
			t.Errorf("worker/.node-version = %q, want %q", nodeVersionFile, strings.TrimPrefix(pinnedNodeVersion, "v"))
		}
	})

	t.Run("package pins", func(t *testing.T) {
		var manifest packageManifest
		decodeWorkerJSON(t, "package.json", &manifest)
		if !maps.Equal(manifest.Dependencies, pinnedDependencies) {
			t.Errorf("worker/package.json dependencies = %v, want exactly %v (exact versions, no ranges)", manifest.Dependencies, pinnedDependencies)
		}
		if !maps.Equal(manifest.DevDependencies, pinnedDevDependencies) {
			t.Errorf("worker/package.json devDependencies = %v, want exactly %v (exact versions, no ranges)", manifest.DevDependencies, pinnedDevDependencies)
		}
	})

	t.Run("installed pins", func(t *testing.T) {
		for _, pins := range []map[string]string{pinnedDependencies, pinnedDevDependencies} {
			for name, pinned := range pins {
				var installed packageManifest
				decodeWorkerJSON(t, path.Join("node_modules", name, "package.json"), &installed)
				if installed.Version != pinned {
					t.Errorf("installed %s = %q, want %q", name, installed.Version, pinned)
				}
			}
		}
	})

	t.Run("lockfile hash", func(t *testing.T) {
		sum := sha256.Sum256(readWorkerFile(t, "package-lock.json"))
		got := hex.EncodeToString(sum[:])
		recorded, err := os.ReadFile(filepath.Join("testdata", "worker-lock.sha256"))
		if err != nil {
			t.Fatal(err)
		}
		if want := strings.TrimSpace(string(recorded)); got != want {
			t.Errorf("worker/package-lock.json SHA-256 = %s, recorded %s in internal/piworker/testdata/worker-lock.sha256: "+
				"a lockfile change is a dependency change and needs the user's approval before the recorded hash is updated", got, want)
		}
	})

	t.Run("no provider credentials", func(t *testing.T) {
		if !workerRequired() {
			t.Skip("checks the loop environment (env.sh unsets provider credentials); set GRANJA_REQUIRE_WORKER=1 to run it")
		}
		for _, variable := range os.Environ() {
			name, _, _ := strings.Cut(variable, "=")
			if isProviderCredential(name) {
				t.Errorf("provider credential variable %s is set; TASK-009 runs with no provider credentials (source the loop's env.sh)", name)
			}
		}
	})

	lock := readLockfile(t)

	t.Run("lockfile entries", func(t *testing.T) {
		if lock.LockfileVersion != 3 {
			t.Errorf("lockfileVersion = %d, want 3", lock.LockfileVersion)
		}
		for location, entry := range lock.Packages {
			if location == "" {
				continue
			}
			if !exactVersion.MatchString(entry.Version) {
				t.Errorf("lockfile %s: version %q is not an exact version", location, entry.Version)
			}
			if resolved, err := url.Parse(entry.Resolved); err != nil || resolved.Scheme != "https" || resolved.Host != registryHost {
				t.Errorf("lockfile %s: resolved %q is not https://%s", location, entry.Resolved, registryHost)
			}
			if !strings.HasPrefix(entry.Integrity, "sha512-") {
				t.Errorf("lockfile %s: integrity %q is not sha512", location, entry.Integrity)
			}
			if allowed, ok := allowedInstallScripts[location]; entry.HasInstallScript && (!ok || allowed.version != entry.Version) {
				t.Errorf("lockfile %s@%s: package has an install script that is not allowlisted", location, entry.Version)
			}
		}
	})

	t.Run("installed tree", func(t *testing.T) {
		installed := installedPackages(t)
		if len(installed) == 0 {
			t.Fatal("no installed package found under worker/node_modules")
		}
		for location, pkg := range installed {
			entry, ok := lock.Packages[location]
			if !ok {
				t.Errorf("installed %s is not in worker/package-lock.json", location)
			} else if pkg.Version != entry.Version {
				t.Errorf("installed %s = %q, lockfile says %q", location, pkg.Version, entry.Version)
			}
			for _, hook := range []string{"preinstall", "install", "postinstall"} {
				command, ok := pkg.Scripts[hook]
				if ok && allowedInstallScripts[location] != (installScript{pkg.Version, hook, command}) {
					t.Errorf("installed %s@%s has a %s script %q that is not allowlisted", location, pkg.Version, hook, command)
				}
			}
			if _, err := os.Stat(filepath.Join(workerDir, location, "binding.gyp")); err == nil {
				t.Errorf("installed %s has binding.gyp (an implicit install script); none is allowed", location)
			}
		}
	})
}

// requireWorkerToolchain skips unless the pinned worker toolchain is present
// (worker/node_modules installed and node -v is the pinned version), so a
// plain go test ./... stays green on any checkout. GRANJA_REQUIRE_WORKER=1
// makes an absent toolchain a failure.
func requireWorkerToolchain(t *testing.T) {
	t.Helper()
	required := os.Getenv("GRANJA_REQUIRE_WORKER")
	if required != "" && required != "1" {
		t.Fatalf("GRANJA_REQUIRE_WORKER = %q, want 1 or unset", required)
	}
	var absent []string
	if _, err := os.Stat(filepath.Join(workerDir, "node_modules")); err != nil {
		absent = append(absent, "worker/node_modules (cd worker && npm ci --ignore-scripts)")
	}
	if output, err := exec.Command("node", "-v").Output(); err != nil {
		absent = append(absent, "node on PATH (node -v: "+err.Error()+")")
	} else if got := strings.TrimSpace(string(output)); got != pinnedNodeVersion {
		absent = append(absent, "node -v = "+got+", want "+pinnedNodeVersion+" first on PATH (source the loop's env.sh)")
	}
	if len(absent) == 0 {
		return
	}
	message := "pinned worker toolchain absent: " + strings.Join(absent, ", ")
	if workerRequired() {
		t.Fatal(message + " (GRANJA_REQUIRE_WORKER=1)")
	}
	t.Skip(message + "; set GRANJA_REQUIRE_WORKER=1 to make this a failure")
}

// workerRequired reports GRANJA_REQUIRE_WORKER=1: the loop and gate environment
// (env.sh), where the worker tests and their environment checks must run.
func workerRequired() bool { return os.Getenv("GRANJA_REQUIRE_WORKER") == "1" }

func isProviderCredential(name string) bool {
	if slices.Contains(providerCredentialVariables, name) {
		return true
	}
	return slices.ContainsFunc(providerCredentialPrefixes, func(prefix string) bool { return strings.HasPrefix(name, prefix) })
}

func readWorkerFile(t *testing.T, name string) []byte {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(workerDir, filepath.FromSlash(name)))
	if err != nil {
		t.Fatal(err)
	}
	return content
}

func decodeWorkerJSON(t *testing.T, name string, value any) {
	t.Helper()
	if err := json.Unmarshal(readWorkerFile(t, name), value); err != nil {
		t.Fatalf("decode worker/%s: %v", name, err)
	}
}

func readLockfile(t *testing.T) lockfile {
	t.Helper()
	var lock lockfile
	decodeWorkerJSON(t, "package-lock.json", &lock)
	return lock
}

// installedPackages reads every package.json under worker/node_modules, keyed
// by its location as the lockfile writes it (node_modules/a/node_modules/@s/b).
func installedPackages(t *testing.T) map[string]packageManifest {
	t.Helper()
	installed := map[string]packageManifest{}
	var collect func(location string)
	collect = func(location string) {
		entries, err := os.ReadDir(filepath.Join(workerDir, location))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			name := entry.Name()
			if !entry.IsDir() || strings.HasPrefix(name, ".") {
				continue
			}
			if strings.HasPrefix(name, "@") {
				collect(path.Join(location, name))
				continue
			}
			packageLocation := path.Join(location, name)
			var pkg packageManifest
			decodeWorkerJSON(t, path.Join(packageLocation, "package.json"), &pkg)
			installed[packageLocation] = pkg
			if _, err := os.Stat(filepath.Join(workerDir, packageLocation, "node_modules")); err == nil {
				collect(path.Join(packageLocation, "node_modules"))
			}
		}
	}
	collect("node_modules")
	return installed
}
