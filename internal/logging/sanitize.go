package logging

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"unicode/utf8"

	"github.com/alecthomas/errors"
)

// sanitizeHandler escapes control characters in log records before they reach the handler that writes them.
//
// Decoded URL paths let a client log any byte, and the text handler passes ANSI escapes through verbatim, so a client
// could erase and rewrite lines an operator has seen. Escaping here covers every call site, including errors.
type sanitizeHandler struct {
	inner slog.Handler
}

func (h *sanitizeHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *sanitizeHandler) Handle(ctx context.Context, r slog.Record) error {
	clean := slog.NewRecord(r.Time, r.Level, sanitizeString(r.Message), r.PC)
	r.Attrs(func(a slog.Attr) bool {
		clean.AddAttrs(sanitizeAttr(a))
		return true
	})
	return errors.Wrap(h.inner.Handle(ctx, clean), "handle log record")
}

func (h *sanitizeHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	clean := make([]slog.Attr, 0, len(attrs))
	for _, attr := range attrs {
		clean = append(clean, sanitizeAttr(attr))
	}
	return &sanitizeHandler{inner: h.inner.WithAttrs(clean)}
}

func (h *sanitizeHandler) WithGroup(name string) slog.Handler {
	return &sanitizeHandler{inner: h.inner.WithGroup(sanitizeString(name))}
}

func sanitizeAttr(attr slog.Attr) slog.Attr {
	return slog.Attr{Key: sanitizeString(attr.Key), Value: sanitizeValue(attr.Value)}
}

func sanitizeValue(v slog.Value) slog.Value {
	switch v.Kind() {
	case slog.KindString:
		return slog.StringValue(sanitizeString(v.String()))

	case slog.KindGroup:
		group := v.Group()
		clean := make([]slog.Attr, 0, len(group))
		for _, attr := range group {
			clean = append(clean, sanitizeAttr(attr))
		}
		return slog.GroupValue(clean...)

	case slog.KindLogValuer:
		return sanitizeValue(v.Resolve())

	case slog.KindAny:
		// Errors quote the input that failed, so they need the same treatment as strings.
		//
		// Handlers already encode byte slices; fmt recovers from panics in Error/String. The value is only replaced when
		// escaping changed something, so well-behaved values format exactly as they always did.
		if _, ok := v.Any().([]byte); ok {
			return v
		}
		text := fmt.Sprintf("%v", v.Any())
		clean := sanitizeString(text)
		if clean == text {
			return v
		}
		return slog.StringValue(clean)

	// The remaining kinds have no client-supplied text: the handler formats them from the value itself.
	case slog.KindBool, slog.KindDuration, slog.KindFloat64,
		slog.KindInt64, slog.KindTime, slog.KindUint64:
		return v

	default:
		return v
	}
}

// sanitizeString escapes control characters and invalid UTF-8 bytes, returning strings with neither unchanged.
//
// A lone 0x9b is a C1 CSI to a latin-1 terminal, and re-encoding sinks would choose their own handling. The braces
// matter: the text handler turns a literal "\x1b" back into a real escape byte after quoting.
func sanitizeString(s string) string {
	if utf8.ValidString(s) && !strings.ContainsFunc(s, isControl) {
		return s
	}

	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && size == 1:
			fmt.Fprintf(&b, `\x{%02x}`, s[i])

		case isControl(r):
			fmt.Fprintf(&b, `\x{%02x}`, r)

		default:
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

func isControl(r rune) bool { //nolint:privatedoc // U+009B is a CSI like ESC-[; newlines keep records one line
	return r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f)
}
