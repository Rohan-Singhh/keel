package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

const defaultAddr = "http://127.0.0.1:7070"

// submit sends one job to a running node and prints the answer.
func submit(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("submit", flag.ContinueOnError)
	addr := fs.String("addr", defaultAddr, "node URL")
	key := fs.String("key", "", "idempotency key")
	maxAttempts := fs.Int("max-attempts", 0, "attempts before dead letter (0: node default)")
	delay := fs.Duration("delay", 0, "wait this long before the first try")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 2 {
		return errors.New("usage: keelctl submit [flags] <queue> <payload-json>")
	}
	payload := json.RawMessage(fs.Arg(1))
	if !json.Valid(payload) {
		return errors.New("payload is not valid JSON")
	}
	body, err := json.Marshal(map[string]any{
		"queue":           fs.Arg(0),
		"payload":         payload,
		"idempotency_key": *key,
		"max_attempts":    *maxAttempts,
		"delay_ms":        delay.Milliseconds(),
	})
	if err != nil {
		return err
	}
	return call(out, "POST", *addr+"/v1/jobs", body)
}

// status prints one job, or with no id the node's stats.
func status(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	addr := fs.String("addr", defaultAddr, "node URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	switch fs.NArg() {
	case 0:
		return call(out, "GET", *addr+"/v1/stats", nil)
	case 1:
		return call(out, "GET", *addr+"/v1/jobs/"+url.PathEscape(fs.Arg(0)), nil)
	default:
		return errors.New("usage: keelctl status [flags] [<job-id>]")
	}
}

// call sends a request and prints the JSON answer indented. An error answer
// ({"error", "code"}) becomes a Go error.
func call(out io.Writer, method, target string, body []byte) error {
	req, err := http.NewRequest(method, target, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 30 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if res.StatusCode >= 300 {
		var e struct{ Error, Code string }
		if json.Unmarshal(raw, &e) == nil && e.Code != "" {
			return fmt.Errorf("%s: %s (%d)", e.Code, e.Error, res.StatusCode)
		}
		return fmt.Errorf("%s: %s", res.Status, raw)
	}
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, raw, "", "  "); err != nil {
		_, err = out.Write(raw)
		return err
	}
	_, err = fmt.Fprintln(out, pretty.String())
	return err
}
