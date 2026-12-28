package turso

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// Each file issue_<N>_test.go reproduces the open GitHub issue N.
// The body of each test asserts the correct behavior, and issueRepro inverts the result.
// While the issue is open, the body fails with a message that contains want, and the test passes.
// When a change fixes the issue, the body passes and the test fails with "issue #N fixed".
// Then remove issueRepro and move the test to a regular test file.
// A body failure without want in its message fails the test, so an unrelated error does not count.
//
// Run: go test -run 'TestIssue' -v .
func issueRepro(t *testing.T, n int, want string, body func(t testing.TB)) {
	t.Helper()
	rec := &recordingTB{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		body(rec)
	}()
	<-done
	rec.mu.Lock()
	defer rec.mu.Unlock()
	msgs := strings.Join(rec.msgs, "\n")
	switch {
	case rec.skipped:
		t.Skipf("issue #%d: body skipped: %s", n, msgs)
	case !rec.failed:
		t.Fatalf("issue #%d fixed: the body passes. Remove issueRepro and move the test to a regular test file", n)
	case !strings.Contains(msgs, want):
		t.Fatalf("issue #%d: the body fails for an unrelated reason (want %q):\n%s", n, want, msgs)
	default:
		t.Logf("issue #%d reproduces:\n%s", n, msgs)
	}
}

// recordingTB records failures instead of reporting them to the real test.
// FailNow and SkipNow stop the goroutine of the body.
type recordingTB struct {
	testing.TB
	mu      sync.Mutex
	failed  bool
	skipped bool
	msgs    []string
}

func (r *recordingTB) record(failed bool, msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if failed {
		r.failed = true
	}
	if msg != "" {
		r.msgs = append(r.msgs, msg)
	}
}

func (r *recordingTB) Helper() {}

func (r *recordingTB) Fail() { r.record(true, "") }

func (r *recordingTB) FailNow() {
	r.record(true, "")
	runtime.Goexit()
}

func (r *recordingTB) Failed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failed
}

func (r *recordingTB) Log(args ...any) { r.record(false, fmt.Sprintln(args...)) }

func (r *recordingTB) Logf(format string, args ...any) { r.record(false, fmt.Sprintf(format, args...)) }

func (r *recordingTB) Error(args ...any) { r.record(true, fmt.Sprintln(args...)) }

func (r *recordingTB) Errorf(format string, args ...any) {
	r.record(true, fmt.Sprintf(format, args...))
}

func (r *recordingTB) Fatal(args ...any) {
	r.Error(args...)
	runtime.Goexit()
}

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.Errorf(format, args...)
	runtime.Goexit()
}

func (r *recordingTB) SkipNow() {
	r.mu.Lock()
	r.skipped = true
	r.mu.Unlock()
	runtime.Goexit()
}

func (r *recordingTB) Skip(args ...any) {
	r.record(false, fmt.Sprintln(args...))
	r.SkipNow()
}

func (r *recordingTB) Skipf(format string, args ...any) {
	r.record(false, fmt.Sprintf(format, args...))
	r.SkipNow()
}

func (r *recordingTB) Skipped() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.skipped
}
