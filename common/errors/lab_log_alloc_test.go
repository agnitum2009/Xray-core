package errors

import (
	"context"
	stderrors "errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/xtls/xray-core/common/log"
)

type labLogRecordingHandler struct {
	mu       sync.Mutex
	messages []log.Message
}

func (h *labLogRecordingHandler) Handle(message log.Message) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.messages = append(h.messages, message)
}

func (h *labLogRecordingHandler) snapshot() []log.Message {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]log.Message(nil), h.messages...)
}

type labLogSeverityHandler struct {
	labLogRecordingHandler
	threshold log.Severity
}

func (h *labLogSeverityHandler) ShouldLog(severity log.Severity) bool {
	return severity <= h.threshold
}

type labLogInnerSeverityError struct {
	severity log.Severity
}

func (e labLogInnerSeverityError) Error() string {
	return "inner error"
}

func (e labLogInnerSeverityError) Severity() log.Severity {
	return e.severity
}

func labLogRestoreDefaultHandler() {
	log.RegisterHandler(log.NewLogger(log.CreateStdoutLogWriter()))
}

func TestLabLogShouldLogMatrix(t *testing.T) {
	t.Cleanup(labLogRestoreDefaultHandler)
	ctx := context.Background()

	t.Run("custom handler without filter", func(t *testing.T) {
		handler := &labLogRecordingHandler{}
		log.RegisterHandler(handler)
		if !log.ShouldLog(log.Severity_Debug) {
			t.Fatal("custom handler without SeverityFilter must remain enabled")
		}
		LogDebug(ctx, "plain-custom-debug")
		messages := handler.snapshot()
		if len(messages) != 1 || !strings.Contains(messages[0].String(), "plain-custom-debug") {
			t.Fatalf("custom handler did not receive Debug message: %v", messages)
		}
	})

	t.Run("warning filter", func(t *testing.T) {
		handler := &labLogSeverityHandler{threshold: log.Severity_Warning}
		log.RegisterHandler(handler)
		for _, severity := range []log.Severity{log.Severity_Debug, log.Severity_Info} {
			if log.ShouldLog(severity) {
				t.Fatalf("severity %v should be suppressed", severity)
			}
		}
		for _, severity := range []log.Severity{log.Severity_Warning, log.Severity_Error} {
			if !log.ShouldLog(severity) {
				t.Fatalf("severity %v should be accepted", severity)
			}
		}

		LogDebug(ctx, "filtered-debug")
		LogInfo(ctx, "filtered-info")
		LogWarning(ctx, "filtered-warning")
		LogError(ctx, "filtered-error")
		messages := handler.snapshot()
		if len(messages) != 2 {
			t.Fatalf("got %d messages, want warning and error only", len(messages))
		}
		if !strings.Contains(messages[0].String(), "filtered-warning") || !strings.Contains(messages[1].String(), "filtered-error") {
			t.Fatalf("unexpected filtered messages: %v, %v", messages[0], messages[1])
		}
	})
}

func TestLabInnerSeverityPreserved(t *testing.T) {
	plain := stderrors.New("plain")
	severities := []log.Severity{
		log.Severity_Unknown,
		log.Severity_Error,
		log.Severity_Warning,
		log.Severity_Info,
		log.Severity_Debug,
	}
	for _, outer := range severities {
		inners := []error{nil, plain}
		for _, innerSeverity := range severities {
			inners = append(inners, labLogInnerSeverityError{severity: innerSeverity})
		}
		for _, inner := range inners {
			got := effectiveLogSeverity(outer, inner)
			want := GetSeverity(&Error{severity: outer, inner: inner})
			if got != want {
				t.Fatalf("effectiveLogSeverity(%v, %T) = %v, GetSeverity = %v", outer, inner, got, want)
			}
		}
	}

	innerWarning := labLogInnerSeverityError{severity: log.Severity_Warning}
	infoError := New("x").Base(innerWarning).AtInfo()
	if got := effectiveLogSeverity(log.Severity_Info, innerWarning); got != log.Severity_Warning || got != GetSeverity(infoError) {
		t.Fatalf("Info with Warning inner: effective=%v, GetSeverity=%v", got, GetSeverity(infoError))
	}
	innerDebug := labLogInnerSeverityError{severity: log.Severity_Debug}
	warningError := New("x").Base(innerDebug).AtWarning()
	if got := effectiveLogSeverity(log.Severity_Warning, innerDebug); got != log.Severity_Warning || got != GetSeverity(warningError) {
		t.Fatalf("Warning with Debug inner: effective=%v, GetSeverity=%v", got, GetSeverity(warningError))
	}

	t.Cleanup(labLogRestoreDefaultHandler)
	handler := &labLogSeverityHandler{threshold: log.Severity_Warning}
	log.RegisterHandler(handler)
	ctx := context.Background()
	LogInfoInner(ctx, innerWarning, "info-inner-warning")
	LogWarningInner(ctx, innerDebug, "warning-inner-debug")
	messages := handler.snapshot()
	if len(messages) != 2 {
		t.Fatalf("got %d messages, want both inner-severity boundary messages", len(messages))
	}
	if !strings.Contains(messages[0].String(), "info-inner-warning") || !strings.Contains(messages[1].String(), "warning-inner-debug") {
		t.Fatalf("unexpected inner-severity messages: %v, %v", messages[0], messages[1])
	}
}

func labLogRefCallerName(pc uintptr) string {
	function := runtime.FuncForPC(pc)
	if function == nil {
		return ""
	}
	details := function.Name()
	if len(details) >= trim {
		details = details[trim:]
	}
	i := strings.Index(details, ".")
	if i > 0 {
		details = details[:i]
	}
	return details
}

func TestLabCallerCacheConcurrent(t *testing.T) {
	pcs := []uintptr{
		reflect.ValueOf(TestLabCallerCacheConcurrent).Pointer(),
		reflect.ValueOf(New).Pointer(),
	}
	for _, pc := range pcs {
		want := labLogRefCallerName(pc)
		if got := callerName(pc); got != want {
			t.Fatalf("callerName(%x) = %q, reference = %q", pc, got, want)
		}
		if want != "common/errors" {
			t.Fatalf("reference caller name = %q, want common/errors", want)
		}
	}

	const goroutines = 16
	var wg sync.WaitGroup
	errorsCh := make(chan error, goroutines)
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			for iteration := 0; iteration < 100; iteration++ {
				for _, pc := range pcs {
					want := labLogRefCallerName(pc)
					if got := callerName(pc); got != want {
						errorsCh <- fmt.Errorf("callerName(%x) = %q, want %q", pc, got, want)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errorsCh)
	for err := range errorsCh {
		t.Error(err)
	}
}

func BenchmarkLabLogSuppressed(b *testing.B) {
	b.Cleanup(labLogRestoreDefaultHandler)
	log.RegisterHandler(&labLogSeverityHandler{threshold: log.Severity_Warning})
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		LogDebug(ctx, "v", 123)
	}
}
