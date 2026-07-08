package sntable_test

import (
	"bytes"
	"errors"
	"testing"
)

func equal[T comparable](t *testing.T, got, want T, ctx ...any) {
	t.Helper()
	if got != want {
		t.Fatalf("got %v, want %v%s", got, want, ctxMsg(ctx))
	}
}

func isTrue(t *testing.T, got bool, ctx ...any) {
	t.Helper()
	if !got {
		t.Fatalf("expected true%s", ctxMsg(ctx))
	}
}

func isFalse(t *testing.T, got bool, ctx ...any) {
	t.Helper()
	if got {
		t.Fatalf("expected false%s", ctxMsg(ctx))
	}
}

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func errIs(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("got error %v, want %v", err, target)
	}
}

func errMsg(t *testing.T, err error, msg string) {
	t.Helper()
	if err == nil || err.Error() != msg {
		t.Fatalf("got error %v, want %q", err, msg)
	}
}

func hasSuffix(t *testing.T, got []byte, sfx string, ctx ...any) {
	t.Helper()
	if !bytes.HasSuffix(got, []byte(sfx)) {
		t.Fatalf("%q does not have suffix %q%s", got, sfx, ctxMsg(ctx))
	}
}

// approx asserts got is within tol of want.
func approx(t *testing.T, got, want, tol int) {
	t.Helper()
	if d := got - want; d < -tol || d > tol {
		t.Fatalf("got %d, want %d ±%d", got, want, tol)
	}
}

func hasPos(t *testing.T, x interface{ Pos() int }, want int, ctx ...any) {
	t.Helper()
	equal(t, x.Pos(), want, ctx...)
}

func ctxMsg(ctx []any) string {
	if len(ctx) == 0 {
		return ""
	}
	if s, ok := ctx[0].(string); ok {
		return " (" + s + ")"
	}
	return ""
}
