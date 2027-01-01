package connector

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"slices"
	"sync/atomic"
	"time"

	"github.com/beeper/chatgpt-dots/pkg/chatgpt"
	"github.com/imroc/req/v3"
	"github.com/rs/zerolog"
)

func (c *Connector) SupportsProxy() {}

func (c *Connector) hasProxy() bool {
	return c.bridge.Config.Proxy.IsConfigured()
}

var browserHeaders = map[string]string{
	"Accept":             "*/*",
	"Accept-Language":    "en-US,en;q=0.9",
	"Referer":            "https://chatgpt.com/",
	"Sec-Ch-Ua":          `"Not_A Brand";v="8", "Chromium";v="141", "Google Chrome";v="141"`,
	"Sec-Ch-Ua-Mobile":   "?0",
	"Sec-Ch-Ua-Platform": `"Linux"`,
	"Sec-Fetch-Dest":     "empty",
	"Sec-Fetch-Mode":     "cors",
	"Sec-Fetch-Site":     "same-origin",
}

var cloudflareCookies = []string{"__cf_bm", "__cflb", "_cfuvid", "cf_clearance"}

const proxyRefreshInterval = 12 * time.Hour

type egress struct {
	api       *req.Transport
	websocket *http.Transport
	cookies   *cookiejar.Jar
	proxyHost string
	failed    atomic.Bool
}

func newEgress(proxy *url.URL) *egress {
	api := req.C().ImpersonateChrome()
	websocket := http.DefaultTransport.(*http.Transport).Clone()
	var proxyHost string
	if proxy != nil {
		api.SetProxy(http.ProxyURL(proxy))
		websocket.Proxy = http.ProxyURL(proxy)
		proxyHost = proxy.Host
	}
	cookies, _ := cookiejar.New(nil)
	return &egress{api: api.GetTransport(), websocket: websocket, cookies: cookies, proxyHost: proxyHost}
}

func (t *proxyTransport) host() string {
	if t == nil {
		return ""
	}
	if current := t.current.Load(); current != nil {
		return current.proxyHost
	}
	return ""
}

func (t *proxyTransport) isFailed() bool {
	if t == nil {
		return false
	}
	current := t.current.Load()
	return current != nil && current.failed.Load()
}

func (t *proxyTransport) currentEgress() *egress {
	if t == nil {
		return nil
	}
	return t.current.Load()
}

func (t *proxyTransport) clearFailed(e *egress) {
	if t == nil || e == nil {
		return
	}
	if t.current.Load() == e {
		e.failed.Store(false)
	}
}

func (t *proxyTransport) stale() bool {
	refreshAt := t.refreshAt.Load()
	return refreshAt != 0 && time.Now().UnixNano() >= refreshAt
}

func (t *proxyTransport) postponeRefresh(d time.Duration) {
	t.refreshAt.Store(time.Now().Add(d).UnixNano())
}

func (e *egress) close() {
	e.api.CloseIdleConnections()
	e.websocket.CloseIdleConnections()
}

type proxyTransport struct {
	connector *Connector
	log       zerolog.Logger
	current   atomic.Pointer[egress]
	refreshAt atomic.Int64
}

type proxyBody struct {
	io.ReadCloser
	egress   *egress
	log      zerolog.Logger
	ctx      context.Context
	host     string
	path     string
	closed   atomic.Bool
	reported atomic.Bool
}

func (b *proxyBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && !errors.Is(err, io.EOF) && !b.closed.Load() && b.ctx.Err() != context.Canceled && b.reported.CompareAndSwap(false, true) {
		b.egress.failed.Store(true)
		b.log.Warn().Err(err).
			Str("proxy_host", b.egress.proxyHost).
			Str("host", b.host).
			Str("path", b.path).
			Msg("ChatGPT transport error")
	}
	return n, err
}

func (b *proxyBody) Close() error {
	b.closed.Store(true)
	return b.ReadCloser.Close()
}

func (t *proxyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	current := t.current.Load()
	r = r.Clone(r.Context())
	for _, cookie := range current.cookies.Cookies(r.URL) {
		r.AddCookie(cookie)
	}
	var transport http.RoundTripper = current.websocket
	if r.Header.Get("Upgrade") == "" {
		for key, value := range browserHeaders {
			if r.Header.Get(key) == "" {
				r.Header.Set(key, value)
			}
		}
		transport = current.api
	}
	resp, err := transport.RoundTrip(r)
	if err != nil {
		if r.Context().Err() != context.Canceled && !chatgpt.IsPreparePath(r.URL.Path) {
			current.failed.Store(true)
			t.log.Warn().Err(err).
				Str("proxy_host", current.proxyHost).
				Str("host", r.URL.Host).
				Str("path", r.URL.Path).
				Msg("ChatGPT transport error")
		}
		return nil, err
	}
	gatewayError := false
	if !chatgpt.IsPreparePath(r.URL.Path) {
		switch resp.StatusCode {
		case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			gatewayError = true
			current.failed.Store(true)
			t.log.Warn().
				Int("status", resp.StatusCode).
				Str("proxy_host", current.proxyHost).
				Str("host", r.URL.Host).
				Str("path", r.URL.Path).
				Msg("ChatGPT gateway error")
		}
	}
	var keep []*http.Cookie
	for _, cookie := range resp.Cookies() {
		if slices.Contains(cloudflareCookies, cookie.Name) {
			keep = append(keep, cookie)
		}
	}
	current.cookies.SetCookies(r.URL, keep)
	if !gatewayError && !chatgpt.IsPreparePath(r.URL.Path) && r.Header.Get("Upgrade") == "" && r.Header.Get("Authorization") != "" &&
		resp.Body != nil && resp.Body != http.NoBody &&
		r.URL.Path != "/backend-api/estuary/content" && r.URL.Path != "/backend-api/estuary/content/" {
		resp.Body = &proxyBody{
			ReadCloser: resp.Body,
			egress:     current,
			log:        t.log,
			ctx:        r.Context(),
			host:       r.URL.Host,
			path:       r.URL.Path,
		}
	}
	return resp, nil
}

func (t *proxyTransport) update(ctx context.Context, reason string) error {
	if t.isFailed() {
		reason = "reconnect"
	}
	addr, err := t.connector.bridge.GetProxy(ctx, reason)
	if err != nil {
		return err
	}
	var proxy *url.URL
	if addr != "" {
		proxy, err = url.Parse(addr)
		if err != nil {
			return errors.New("invalid proxy address")
		}
		t.log.Info().Str("reason", reason).Str("proxy_host", proxy.Host).Msg("Using proxy")
	}
	if t.connector.bridge.Config.Proxy.LookupURL != "" {
		t.refreshAt.Store(time.Now().Add(proxyRefreshInterval).UnixNano())
	}
	next := newEgress(proxy)
	if old := t.current.Load(); old != nil && old.proxyHost == next.proxyHost {
		next.cookies = old.cookies
	}
	if old := t.current.Swap(next); old != nil {
		old.close()
	}
	return nil
}
