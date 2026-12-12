package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

func validEndpoint(endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "http" || u.User != nil || strings.ContainsAny(endpoint, "?#") {
		return false
	}
	if u.Host == "127.0.0.1" || u.Host == "[::1]" {
		return true
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil || (host != "127.0.0.1" && host != "::1") || u.Host != net.JoinHostPort(host, port) {
		return false
	}
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && n != 0
}

func localHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DialContext:            (&net.Dialer{Timeout: timeout}).DialContext,
			DisableCompression:     true,
			IdleConnTimeout:        30 * time.Second,
			MaxResponseHeaderBytes: 16 << 10,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// export returns the number of rejected records. Retries reuse identical bytes and IDs.
func (c *Client) export(ctx context.Context, records []logRecord) int {
	body, err := encodeBatch(c.resource, records)
	if err != nil {
		return len(records)
	}
	const attempts = 3
	for attempt := range attempts {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
		if err != nil {
			return len(records)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.http.Do(req)
		delay := (50 * time.Millisecond) << attempt
		if err == nil {
			if resp.StatusCode == http.StatusOK {
				return rejected(resp.Body, len(records))
			}
			resp.Body.Close()
			// OTLP/HTTP defines these four statuses as retryable.
			switch resp.StatusCode {
			case 429, 502, 503, 504:
			default:
				return len(records)
			}
			if retry := resp.Header.Get("Retry-After"); retry != "" {
				if seconds, err := strconv.ParseUint(retry, 10, 32); err == nil {
					delay = max(delay, time.Duration(seconds)*time.Second)
				} else if when, err := http.ParseTime(retry); err == nil {
					delay = max(delay, time.Until(when))
				}
			}
		}
		if attempt == attempts-1 || delay > time.Second {
			break
		}
		select {
		case <-ctx.Done():
			return len(records)
		case <-time.After(delay):
		}
	}
	return len(records)
}

func rejected(body io.ReadCloser, total int) int {
	defer body.Close()
	const limit = 8 << 10
	data, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil || len(data) > limit {
		return total
	}
	var result struct {
		Partial struct {
			Rejected json.Number `json:"rejectedLogRecords"`
		} `json:"partialSuccess"`
	}
	if json.Unmarshal(data, &result) != nil || bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return total
	}
	if result.Partial.Rejected == "" {
		return 0
	}
	n, err := result.Partial.Rejected.Int64()
	if err != nil || n < 0 || n > int64(total) {
		return total
	}
	return int(n)
}
