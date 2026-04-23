//go:build !windows
// +build !windows

package main

import (
	"encoding/json"
	"fmt"
	"io/ioutil"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// writeSleepScript writes an executable shell script that sleeps for ms
// milliseconds and returns its path.
func writeSleepScript(t *testing.T, dir string, ms int) string {
	t.Helper()
	p := filepath.Join(dir, "sleephook.sh")
	if err := ioutil.WriteFile(p, []byte(fmt.Sprintf("#!/bin/sh\nsleep %.3f\n", float64(ms)/1000)), 0755); err != nil {
		t.Fatalf("writing sleep script: %v", err)
	}
	return p
}

// writeConcurrencyHooks writes a hooks.json with a slow-sync hook
// (include-command-output-in-response=true) and a slow-async hook.
func writeConcurrencyHooks(t *testing.T, dir, script string) string {
	t.Helper()
	type h struct {
		ID                   string `json:"id"`
		ExecuteCommand       string `json:"execute-command"`
		WorkDir              string `json:"command-working-directory"`
		CaptureCommandOutput bool   `json:"include-command-output-in-response,omitempty"`
	}
	hooks := []h{
		{ID: "slow-sync", ExecuteCommand: script, WorkDir: "/", CaptureCommandOutput: true},
		{ID: "slow-async", ExecuteCommand: script, WorkDir: "/"},
	}
	data, _ := json.Marshal(hooks)
	p := filepath.Join(dir, "hooks.json")
	if err := ioutil.WriteFile(p, data, 0644); err != nil {
		t.Fatalf("writing hooks.json: %v", err)
	}
	return p
}

// startLimitedWebhook spawns the webhook binary with the given hooks file and
// concurrency flags, waits for it to be ready, and returns a stop function.
func startLimitedWebhook(t *testing.T, webhookBin, hooksFile, ip, port string, extraArgs ...string) (authority string, stop func()) {
	t.Helper()
	args := []string{
		"-hooks=" + hooksFile,
		"-debug",
		"-ip=" + ip,
		"-port=" + port,
	}
	args = append(args, extraArgs...)

	b := &buffer{}
	cmd := exec.Command(webhookBin, args...)
	cmd.Stderr = b
	cmd.Env = webhookEnv()
	cmd.Args[0] = "webhook"
	if err := cmd.Start(); err != nil {
		t.Fatalf("start webhook: %v", err)
	}

	authority = ip + ":" + port
	waitForServerReady(t, authority, &http.Client{})

	return authority, func() {
		killAndWait(cmd)
	}
}

func TestConcurrencyLimit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("skipping on Windows")
	}

	webhookBin, cleanupBin := buildWebhook(t)
	defer cleanupBin()

	tmp, err := ioutil.TempDir("", "webhook-concurrency-test-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmp)

	script := writeSleepScript(t, tmp, 300) // 300 ms per hook
	hooksFile := writeConcurrencyHooks(t, tmp, script)

	// hitEndpoint posts to hookID and sends the status code to results.
	hitEndpoint := func(wg *sync.WaitGroup, results chan<- int, url string) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := &http.Client{Timeout: 5 * time.Second}
			res, reqErr := c.Post(url, "application/json", nil)
			if reqErr != nil {
				results <- -1
				return
			}
			res.Body.Close()
			results <- res.StatusCode
		}()
	}

	countStatuses := func(results <-chan int, n int) (ok200, s503 int) {
		for i := 0; i < n; i++ {
			switch <-results {
			case http.StatusOK:
				ok200++
			case http.StatusServiceUnavailable:
				s503++
			}
		}
		return
	}

	t.Run("sync/queue_full_rejected", func(t *testing.T) {
		ip, port := serverAddress(t)
		authority, stop := startLimitedWebhook(t, webhookBin, hooksFile, ip, port,
			"-max-concurrent-hooks=1",
			"-max-hook-queue=1",
		)
		defer stop()

		url := fmt.Sprintf("http://%s/hooks/slow-sync", authority)
		results := make(chan int, 3)
		var wg sync.WaitGroup

		for i := 0; i < 3; i++ {
			hitEndpoint(&wg, results, url)
		}
		wg.Wait()
		close(results)

		ok200, s503 := countStatuses(results, 3)
		// max-concurrent=1, max-queue=1: 1 runs, 1 queues, 1 rejected.
		if ok200 != 2 || s503 != 1 {
			t.Errorf("sync limit: got %d×200 %d×503, want 2×200 1×503", ok200, s503)
		}
	})

	t.Run("async/queue_full_rejected", func(t *testing.T) {
		ip, port := serverAddress(t)
		authority, stop := startLimitedWebhook(t, webhookBin, hooksFile, ip, port,
			"-max-concurrent-hooks=1",
			"-max-hook-queue=1",
		)
		defer stop()

		url := fmt.Sprintf("http://%s/hooks/slow-async", authority)
		results := make(chan int, 3)
		var wg sync.WaitGroup

		for i := 0; i < 3; i++ {
			hitEndpoint(&wg, results, url)
		}
		wg.Wait()
		close(results)

		ok200, s503 := countStatuses(results, 3)
		// Async: responses are immediate; 1 slot taken, 1 queued, 1 rejected.
		if ok200 != 2 || s503 != 1 {
			t.Errorf("async limit: got %d×200 %d×503, want 2×200 1×503", ok200, s503)
		}
	})

	t.Run("unlimited_passes_through", func(t *testing.T) {
		ip, port := serverAddress(t)
		// No -max-concurrent-hooks: all 3 should succeed.
		authority, stop := startLimitedWebhook(t, webhookBin, hooksFile, ip, port)
		defer stop()

		url := fmt.Sprintf("http://%s/hooks/slow-sync", authority)
		results := make(chan int, 3)
		var wg sync.WaitGroup

		for i := 0; i < 3; i++ {
			hitEndpoint(&wg, results, url)
		}
		wg.Wait()
		close(results)

		ok200, _ := countStatuses(results, 3)
		if ok200 != 3 {
			t.Errorf("unlimited: got %d×200, want 3×200", ok200)
		}
	})

	t.Run("queue_timeout_rejects", func(t *testing.T) {
		ip, port := serverAddress(t)
		// Slot=1, big queue; but a 50ms queue timeout means the second request
		// is rejected (the slow hook holds the slot for 300ms).
		authority, stop := startLimitedWebhook(t, webhookBin, hooksFile, ip, port,
			"-max-concurrent-hooks=1",
			"-max-hook-queue=5",
			"-hook-queue-timeout=50ms",
		)
		defer stop()

		url := fmt.Sprintf("http://%s/hooks/slow-sync", authority)
		results := make(chan int, 2)
		var wg sync.WaitGroup

		for i := 0; i < 2; i++ {
			hitEndpoint(&wg, results, url)
		}
		wg.Wait()
		close(results)

		ok200, s503 := countStatuses(results, 2)
		// First request runs (200), second queues but times out in 50ms (503).
		if ok200 != 1 || s503 != 1 {
			t.Errorf("queue timeout: got %d×200 %d×503, want 1×200 1×503", ok200, s503)
		}
	})

	t.Run("retry_after_header_present", func(t *testing.T) {
		ip, port := serverAddress(t)
		authority, stop := startLimitedWebhook(t, webhookBin, hooksFile, ip, port,
			"-max-concurrent-hooks=1",
			"-max-hook-queue=0", // 0 = unlimited queue... wait, unlimited means never reject
		)
		defer stop()
		_ = authority

		// With max-queue=0 (unlimited), no rejection occurs. Just verify the
		// 503 response has Retry-After by using max-queue=1 instead.
		stop()

		ip2, port2 := serverAddress(t)
		authority2, stop2 := startLimitedWebhook(t, webhookBin, hooksFile, ip2, port2,
			"-max-concurrent-hooks=1",
			"-max-hook-queue=1",
		)
		defer stop2()

		url := fmt.Sprintf("http://%s/hooks/slow-sync", authority2)

		// Fire two requests; first holds slot, second queues, third is rejected.
		var wg sync.WaitGroup
		var got503Header string
		var mu sync.Mutex

		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c := &http.Client{Timeout: 5 * time.Second}
				res, reqErr := c.Post(url, "application/json", nil)
				if reqErr != nil {
					return
				}
				res.Body.Close()
				if res.StatusCode == http.StatusServiceUnavailable {
					mu.Lock()
					got503Header = res.Header.Get("Retry-After")
					mu.Unlock()
				}
			}()
		}
		wg.Wait()

		if got503Header == "" {
			t.Error("503 response missing Retry-After header")
		}
	})
}

// newExecCommand is an alias so the test file compiles whether or not
// exec.Command is shadowed in the package.
func newExecCommand(name string, arg ...string) *exec.Cmd {
	return exec.Command(name, arg...)
}

// Ensure atomic is used (suppress "imported and not used" if a refactor removes direct uses).
var _ = atomic.Int32{}
