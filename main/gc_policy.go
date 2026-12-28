package main

import (
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
)

func planGCPercent(goos string, gogcSet bool, memLimitEnv string, totalMemBytes int64, cgroupLimitBytes int64) (int, string) {
	if gogcSet {
		return 0, "explicit GOGC env"
	}
	if memLimitEnv != "" {
		return 0, "explicit GOMEMLIMIT env"
	}
	if goos == "darwin" {
		return 0, "darwin/ios memory constrained"
	}
	if cgroupLimitBytes > 0 && cgroupLimitBytes < (1<<62) {
		return 0, "cgroup memory limit"
	}
	if totalMemBytes < (1 << 30) {
		return 0, "physical RAM below 1 GiB or unknown"
	}
	return 200, "ample RAM >=1GiB without explicit limits; relax GC 100->200"
}

func parseCgroupMemLimit(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "max" || s == "" {
		return 0
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 || v >= (1<<62) {
		return 0
	}
	return v
}

func parseMemTotalBytes(raw string) int64 {
	for _, line := range strings.Split(raw, "\n") {
		if strings.HasPrefix(line, "MemTotal:") {
			fields := strings.Fields(strings.TrimPrefix(line, "MemTotal:"))
			if len(fields) == 0 {
				return 0
			}
			kb, err := strconv.ParseInt(fields[0], 10, 64)
			if err != nil || kb <= 0 {
				return 0
			}
			return kb * 1024
		}
	}
	return 0
}

// applyDefaultGCPercent relaxes GOGC 100->200 only on RAM-ample hosts with no explicit GC budgets.
func applyDefaultGCPercent() {
	_, gogcSet := os.LookupEnv("GOGC")
	var totalMem int64
	if runtime.GOOS == "linux" {
		if data, err := os.ReadFile("/proc/meminfo"); err == nil {
			totalMem = parseMemTotalBytes(string(data))
		}
	}
	var cgroupLimit int64
	if raw, err := os.ReadFile("/sys/fs/cgroup/memory.max"); err == nil {
		cgroupLimit = parseCgroupMemLimit(string(raw))
	} else if os.IsNotExist(err) {
		if raw, err := os.ReadFile("/sys/fs/cgroup/memory/memory.limit_in_bytes"); err == nil {
			cgroupLimit = parseCgroupMemLimit(string(raw))
		}
	}
	planned, _ := planGCPercent(runtime.GOOS, gogcSet, os.Getenv("GOMEMLIMIT"), totalMem, cgroupLimit)
	if planned > 0 {
		debug.SetGCPercent(planned)
	}
}
