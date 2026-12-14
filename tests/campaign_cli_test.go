package tests

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/TriNguyen52/Go_VSR/internal/cli"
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

func TestRunInvalidFlags(t *testing.T) {
	for _, tc := range []struct {
		args string
		want string
	}{
		{"-seeds 0", "seed range"},
		{"-seed 18446744073709551615 -seeds 2", "seed range"},
		{"-probe stall -replicas 5", "three replicas"},
		{"-probe other", "probe"},
		{"-quorum 0,x", "replica ID"},
		{"-quorum matrix -permanent-fault stopped", "all permanent faults"},
		{"-permanent-fault stopped", "requires"},
		{"-operations 0", "operations"},
		{"-replicas 4", "odd"},
		{"-quorum 0,0", "healthy replica IDs"},
		{"extra", "unexpected argument"},
	} {
		t.Run(tc.args, func(t *testing.T) {
			err := cli.Run(strings.Fields(tc.args), io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestRunAndReplay(t *testing.T) {
	for _, tc := range []struct{ name, args, file string }{
		{"normal", "-operations 2", "seed-1.json"},
		{"quorum", "-quorum 0,1 -fault-until 0", "seed-1-pair-01-stopped.json"},
		{"probe", "-probe baseline", "seed-1-probe-baseline.json"},
		{"durable", "-durable -replicas 5 -operations 1 -fault-until 0", "seed-1-replicas-5-durable.json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			var out bytes.Buffer
			args := append(strings.Fields(tc.args), "-out", dir)
			if err := cli.Run(args, &out, io.Discard); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(out.String(), tc.file) {
				t.Fatalf("unexpected output %q", out.String())
			}
			out.Reset()
			if err := cli.Run([]string{"-replay", filepath.Join(dir, tc.file)}, &out, io.Discard); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(out.String(), "replay identical") {
				t.Fatal(out.String())
			}
			if err := cli.Run(args, io.Discard, io.Discard); !errors.Is(err, os.ErrExist) {
				t.Fatalf("duplicate trace: %v", err)
			}
		})
	}
}
