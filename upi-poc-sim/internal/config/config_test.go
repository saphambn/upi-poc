package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseKeyValueCSV(t *testing.T) {
	got, err := ParseKeyValueCSV("BANK01=http://10.99.1.10:8081, BANK05=http://10.99.2.10:8081")
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if got["BANK01"] != "http://10.99.1.10:8081" || got["BANK05"] != "http://10.99.2.10:8081" {
		t.Fatalf("unexpected map: %+v", got)
	}
	if _, err := ParseKeyValueCSV("BAD_ENTRY"); err == nil {
		t.Fatalf("expected error for malformed pair")
	}
}

func TestLoadPUConfigRequiresSecrets(t *testing.T) {
	t.Setenv("KEYDB_URL", "redis://localhost:6379")
	t.Setenv("ZK_CONNECT", "localhost:2181")
	t.Setenv("ADMIN_TOKEN", "")
	if _, err := LoadPUConfigFromEnv(); err == nil {
		t.Fatalf("expected error when ADMIN_TOKEN is empty")
	}

	t.Setenv("ADMIN_TOKEN", "ephemeral-test-token")
	cfg, err := LoadPUConfigFromEnv()
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if cfg.Mode != ModeSingleWriter {
		t.Fatalf("expected default single-writer, got %s", cfg.Mode)
	}
}

func TestLoadHomeDCMapAndScenario(t *testing.T) {
	dir := t.TempDir()
	mapPath := filepath.Join(dir, "home.yaml")
	err := os.WriteFile(mapPath, []byte(`
banks:
  BANK01:
    homeDc: dc-sg
    standbyDc: dc-han
    capMinor: 5000000000
  BANK05:
    homeDc: dc-han
    standbyDc: dc-sg
    capMinor: 5000000000
`), 0o600)
	if err != nil {
		t.Fatal(err)
	}
	m, err := LoadHomeDCMap(mapPath)
	if err != nil {
		t.Fatalf("LoadHomeDCMap err: %v", err)
	}
	if len(m.Banks) != 2 || len(m.BanksForDC("dc-han")) != 1 {
		t.Fatalf("unexpected map contents: %+v", m)
	}

	sc, err := ParseScenario([]byte(`
scenario: T4
runId: T4-test
tpsPerAgent: 500
durationSeconds: 10
banks:
  distribution: zipf
  zipfS: 1.1
  hotBank: BANK05
  hotShare: 0.4
`))
	if err != nil {
		t.Fatalf("ParseScenario err: %v", err)
	}
	if sc.MaxInFlight != 2000 || sc.RequestTimeoutMs != 6000 {
		t.Fatalf("unexpected scenario defaults: %+v", sc)
	}
}
