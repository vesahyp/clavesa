package service

import (
	"bytes"
	"testing"
)

func TestWarningEchoCopiesOnlyMarkedLines(t *testing.T) {
	var out bytes.Buffer
	w := newWarningEcho(&out)
	warn := "[clavesa] WARNING clavesa_bots: flag_bots ran without session= and event=. Fix: pass session=..."
	// Split across writes, with Spark noise around it and a CRLF.
	for _, chunk := range []string{
		"24/12/16 INFO SparkContext: Running Spark\n[clavesa] WARN",
		"ING clavesa_bots: flag_bots ran without session= and event=. Fix: pass session=...\r\n",
		"[clavesa] spark master = local[*]\n",
	} {
		if _, err := w.Write([]byte(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	_ = w.Close()
	if got, want := out.String(), warn+"\n"; got != want {
		t.Fatalf("echoed %q, want %q", got, want)
	}
}

func TestWarningEchoWritesOnCloseOnceEach(t *testing.T) {
	var out bytes.Buffer
	w := newWarningEcho(&out)
	// Two transforms of one run print the same line; a last line has no newline.
	_, _ = w.Write([]byte("[clavesa] WARNING clavesa_bots: no newline\nnoise\n[clavesa] WARNING clavesa_bots: no newline"))
	if out.Len() != 0 {
		t.Fatalf("echoed before the container exited: %q", out.String())
	}
	_ = w.Close()
	if got := out.String(); got != "[clavesa] WARNING clavesa_bots: no newline\n" {
		t.Fatalf("got %q", got)
	}
}

func TestWarningEchoIgnoresOtherLines(t *testing.T) {
	var out bytes.Buffer
	w := newWarningEcho(&out)
	_, _ = w.Write([]byte("WARN TaskSetManager: Lost task\nwarning: something else\n"))
	_ = w.Close()
	if out.Len() != 0 {
		t.Fatalf("echoed %q", out.String())
	}
}
