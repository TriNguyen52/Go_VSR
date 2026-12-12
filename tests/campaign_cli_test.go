package tests

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestCampaignCLI(t *testing.T) {
	dir := t.TempDir()
	binary := filepath.Join(dir, "vsr-campaign.exe")
	build := exec.Command("go", "build", "-buildvcs=false", "-o", binary, "../cmd/vsr-campaign")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build campaign command: %v\n%s", err, out)
	}
	run := func(t *testing.T, ok bool, message string, args ...string) {
		t.Helper()
		command := exec.Command(binary, args...)
		command.Dir = dir
		out, err := command.CombinedOutput()
		if (err == nil) != ok || !strings.Contains(string(out), message) {
			t.Fatalf("campaign %v: expected success=%t and %q, got %v\n%s", args, ok, message, err, out)
		}
	}

	t.Run("invalid arguments", func(t *testing.T) {
		run(t, false, "flag provided but not defined", "-invalid")
		run(t, false, "unexpected argument", "extra")
	})
	t.Run("record and replay outside a checkout", func(t *testing.T) {
		trace := filepath.Join(dir, "traces", "seed-7.json")
		run(t, true, "campaign passed", "-seed", "7", "-operations", "2", "-out", "traces")
		before, err := os.ReadFile(trace)
		if err != nil {
			t.Fatal(err)
		}
		run(t, false, "already exists", "-seed", "7", "-operations", "3", "-out", "traces")
		after, err := os.ReadFile(trace)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before, after) {
			t.Fatal("existing trace changed")
		}
		run(t, true, "replay identical", "-replay", trace)
		badTrace := filepath.Join(dir, "trailing.json")
		if err := os.WriteFile(badTrace, append(before, []byte("{}")...), 0o600); err != nil {
			t.Fatal(err)
		}
		run(t, false, "invalid trailing trace data", "-replay", badTrace)
	})
}
