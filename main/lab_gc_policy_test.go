package main

import (
	"fmt"
	"os"
	"os/exec"
	"runtime/debug"
	"strings"
	"testing"
)

func TestLabApplyDefaultGCSubprocess(t *testing.T) {
	if os.Getenv("LAB_GC_CHILD") != "1" {
		t.Skip("helper subprocess entrypoint")
	}
	applyDefaultGCPercent()
	got := debug.SetGCPercent(100)
	fmt.Printf("LAB_EFFECTIVE_GOGC=%d\n", got)
}

func TestLabApplyDefaultGCEndToEnd(t *testing.T) {
	for _, tc := range []struct {
		name  string
		extra []string
		want  int
	}{
		{"no explicit budget uses 200 on unbounded ample RAM", nil, 200},
		{"explicit GOGC=50 preserved", []string{"GOGC=50"}, 50},
		{"explicit GOGC=off preserved", []string{"GOGC=off"}, -1},
		{"explicit GOMEMLIMIT preserved", []string{"GOMEMLIMIT=256MiB"}, 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestLabApplyDefaultGCSubprocess$")
			base := []string{"LAB_GC_CHILD=1", "HOME=" + os.TempDir(), "PATH=/usr/bin:/bin"}
			cmd.Env = append(base, tc.extra...)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("child failed: %v\n%s", err, out)
			}
			// On hosts with a cgroup memory limit or <1 GiB RAM the no-budget case intentionally stays 100.
			want := tc.want
			if len(tc.extra) == 0 {
				mem := parseMemTotalBytes(string(mustRead(t, "/proc/meminfo")))
				cg := readTestCgroupLimit()
				planned, _ := planGCPercent("linux", false, "", mem, cg)
				if planned == 0 {
					want = 100
				}
			}
			if !strings.Contains(string(out), fmt.Sprintf("LAB_EFFECTIVE_GOGC=%d", want)) {
				t.Fatalf("effective GOGC mismatch, want %d in output: %s", want, out)
			}
		})
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return b
}

func readTestCgroupLimit() int64 {
	if b, err := os.ReadFile("/sys/fs/cgroup/memory.max"); err == nil {
		return parseCgroupMemLimit(string(b))
	}
	if b, err := os.ReadFile("/sys/fs/cgroup/memory/memory.limit_in_bytes"); err == nil {
		return parseCgroupMemLimit(string(b))
	}
	return 0
}

func TestLabGCPlanMatrix(t *testing.T) {
	cases := []struct {
		name     string
		goos     string
		gogcSet  bool
		memLimit string
		ram      int64
		cgroup   int64
		want     int
	}{
		{"default ample 2GiB", "linux", false, "", 2 << 30, 0, 200},
		{"explicit GOGC", "linux", true, "", 2 << 30, 0, 0},
		{"explicit empty GOGC", "linux", true, "128MiB", 2 << 30, 0, 0},
		{"explicit GOMEMLIMIT", "linux", false, "128MiB", 2 << 30, 0, 0},
		{"darwin", "darwin", false, "", 2 << 30, 0, 0},
		{"cgroup limit", "linux", false, "", 2 << 30, 512 << 20, 0},
		{"huge cgroup ignored", "linux", false, "", 1 << 30, int64(1) << 62, 200},
		{"below 1GiB", "linux", false, "", 512 << 20, 0, 0},
		{"below threshold", "linux", false, "", (1 << 30) - 1, 0, 0},
		{"exact 1GiB", "linux", false, "", 1 << 30, 0, 200},
		{"unknown RAM", "linux", false, "", 0, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := planGCPercent(tc.goos, tc.gogcSet, tc.memLimit, tc.ram, tc.cgroup)
			if got != tc.want || reason == "" {
				t.Fatalf("got (%d, %q), want planned=%d with reason", got, reason, tc.want)
			}
		})
	}
}

func TestLabParseCgroupAndMemTotal(t *testing.T) {
	cgroupCases := map[string]int64{
		"max":                 0,
		"  max\n ":            0,
		"":                    0,
		"   ":                 0,
		"536870912":           536870912,
		"9223372036854771712": 0,
		"-1":                  0,
		"abc":                 0,
	}
	for raw, want := range cgroupCases {
		if got := parseCgroupMemLimit(raw); got != want {
			t.Fatalf("parseCgroupMemLimit(%q) = %d, want %d", raw, got, want)
		}
	}
	if got := parseMemTotalBytes("MemTotal:        2048000 kB\nMemFree:          123 kB\n"); got != 2048000*1024 {
		t.Fatalf("unexpected MemTotal bytes: %d", got)
	}
	if got := parseMemTotalBytes(""); got != 0 {
		t.Fatalf("empty meminfo = %d, want 0", got)
	}
	if got := parseMemTotalBytes("MemTotal: bad kB\n"); got != 0 {
		t.Fatalf("malformed MemTotal = %d, want 0", got)
	}
}
