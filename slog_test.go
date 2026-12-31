package diskqueue

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestSlogLogFunc(t *testing.T) {
	var buf bytes.Buffer
	logf := SlogLogFunc(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.Attr{}
			}
			return a
		},
	})))

	logf(DEBUG, "dropped")
	logf(INFO, "a %d", 1)
	logf(WARN, "b")
	logf(ERROR, "c")
	logf(FATAL, "d")

	Equal(t, "level=INFO msg=\"a 1\"\n"+
		"level=WARN msg=b\n"+
		"level=ERROR msg=c\n"+
		"level=ERROR+4 msg=d\n", buf.String())
}

func TestNewNilLogFunc(t *testing.T) {
	prev := slog.Default()
	defer slog.SetDefault(prev)

	dq := New("test_nil_logf", t.TempDir(), 1024, 4, 1<<10, 2500, 2*time.Second, nil)

	// set after New to check that the default is not captured early
	var buf bytes.Buffer
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))

	Nil(t, dq.Close())
	Equal(t, true, strings.Contains(buf.String(), `msg="DISKQUEUE(test_nil_logf): closing"`))
}
