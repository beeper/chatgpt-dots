package chatgpt

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mau.fi/util/shape"
)

type Credentials struct {
	AccessToken  string `json:"access_token"`
	SessionToken string `json:"session_token,omitempty"`
}
type Identity struct {
	Account, User string
	AccountUser   string
	Email         string
	Issued        time.Time
	Expires       time.Time
}

func (i Identity) IsSelf(member string) bool {
	return member != "" && (member == i.User || member == i.AccountUser)
}

func (c Credentials) Identity() (Identity, error) {
	var out Identity
	parts := strings.Split(c.AccessToken, ".")
	if len(parts) != 3 {
		return out, errors.New("invalid access token; reconnect ChatGPT")
	}
	data, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return out, errors.New("invalid access token encoding")
	}
	var claims struct {
		Iat  int64 `json:"iat"`
		Exp  int64 `json:"exp"`
		Auth struct {
			Account     string `json:"chatgpt_account_id"`
			User        string `json:"chatgpt_user_id"`
			AccountUser string `json:"chatgpt_account_user_id"`
		} `json:"https://api.openai.com/auth"`
		Profile struct {
			Email string `json:"email"`
		} `json:"https://api.openai.com/profile"`
	}
	if json.Unmarshal(data, &claims) != nil || claims.Auth.Account == "" || claims.Auth.User == "" || claims.Exp == 0 {
		return out, errors.New("access token has no supported ChatGPT account identity")
	}
	out = Identity{Account: claims.Auth.Account, User: claims.Auth.User, AccountUser: claims.Auth.AccountUser, Email: claims.Profile.Email, Issued: time.Unix(claims.Iat, 0), Expires: time.Unix(claims.Exp, 0)}
	return out, nil
}

type Profile struct {
	Status string `json:"status"`
	ID     string `json:"id"`
	Name   string `json:"display_name"`
	Room   string `json:"messaging_room_id"`
	Thread string `json:"active_root_thread_id"`
}

func (p Profile) DisplayName() string {
	if name := strings.TrimSpace(p.Name); name != "" {
		return name
	}
	return "Your dot"
}

type Message struct {
	ID                 string                     `json:"id"`
	Created            time.Time                  `json:"created_at"`
	Updated            time.Time                  `json:"updated_at"`
	Sender             string                     `json:"account_user_id"`
	RequestID          string                     `json:"request_id"`
	Deleted            *time.Time                 `json:"deleted_at"`
	Threads            map[string]*ThreadStatus   `json:"-"`
	Reactions          map[string]string          `json:"reactions"`
	ReplyTo            *ReplyTarget               `json:"reply_to,omitempty"`
	ReplyRootMessageID string                     `json:"reply_root_message_id,omitempty"`
	Metadata           map[string]json.RawMessage `json:"message_metadata,omitempty"`
	Content            MessageContent             `json:"content"`
}
type MessageContent struct {
	Text        string            `json:"text"`
	Attachments []json.RawMessage `json:"attachments"`
	Elicitation *Elicitation      `json:"elicitation,omitempty"`
	Unknown     []string          `json:"-"`
}

func (c *MessageContent) UnmarshalJSON(data []byte) error {
	type content MessageContent
	if err := json.Unmarshal(data, (*content)(c)); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	unknown := map[string]json.RawMessage{}
	for key, value := range fields {
		if key != "text" && key != "attachments" && key != "elicitation" && string(value) != "null" {
			unknown[key] = value
		}
	}
	c.Unknown = shape.Keys(unknown)
	return nil
}

type Room struct {
	Type         string        `json:"type"`
	Source       string        `json:"app_source"`
	ID           string        `json:"id"`
	Aeon         string        `json:"aeon_id"`
	ReadReceipts []ReadReceipt `json:"read_receipts"`
	Members      []RoomMember  `json:"members"`
	Latest       []struct {
		ID      string    `json:"id"`
		Created time.Time `json:"created_at"`
	} `json:"latest_messages"`
}
type RoomMember struct {
	ID           string `json:"account_user_id"`
	Aeon         string `json:"aeon_id"`
	Name         string `json:"name"`
	AvatarURL    string `json:"avatar_url"`
	AvatarFileID string `json:"avatar_file_id"`
}

func (r *Room) Member(id string) RoomMember {
	for _, member := range r.Members {
		if member.ID == id {
			return member
		}
	}
	return RoomMember{}
}

func (m RoomMember) AvatarID() string {
	if m.AvatarFileID != "" {
		return m.AvatarFileID
	}
	u, err := url.Parse(m.AvatarURL)
	if err != nil {
		return m.AvatarURL
	}
	switch {
	case strings.HasSuffix(u.Hostname(), ".oaiusercontent.com"):
		u.RawQuery = ""
	case u.Hostname() == "chatgpt.com":
		u.RawQuery = url.Values{"id": u.Query()["id"]}.Encode()
	}
	u.Fragment = ""
	return u.String()
}

func (m RoomMember) AvatarContentMayChange() bool {
	host := m.AvatarURL
	if u, err := url.Parse(m.AvatarURL); err == nil {
		host = u.Hostname()
	}
	return m.AvatarFileID == "" && (host == "gravatar.com" || strings.HasSuffix(host, ".gravatar.com"))
}

type Page struct {
	Items []Message `json:"items"`
	Next  string    `json:"next_cursor"`
	Prev  string    `json:"prev_cursor"`
}

var (
	ErrTransport    = errors.New("ChatGPT transport failed")
	ErrNoPrimaryDot = errors.New("no available primary Dot; select an existing Dot in ChatGPT")
)

type RenewalError struct {
	AccountChanged bool
	UserChanged    bool
	Unreadable     bool
	ExpiresIn      time.Duration
}

func (e *RenewalError) Error() string {
	return "ChatGPT renewal changed identity or returned expired access; reconnect the original account"
}

type HTTPError struct {
	Status             int
	Path               string
	Detail             string
	Code               string
	Body               string
	Challenge          bool
	PrimaryUnavailable bool
}

func newHTTPError(resp *http.Response) *HTTPError {
	failure := &HTTPError{
		Status:    resp.StatusCode,
		Path:      resp.Request.URL.Path,
		Challenge: resp.StatusCode == http.StatusForbidden && resp.Header.Get("cf-mitigated") == "challenge",
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var body struct {
		Detail json.RawMessage `json:"detail"`
		Error  struct {
			Message string `json:"message"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	decoded := json.Unmarshal(raw, &body) == nil
	if decoded {
		failure.Code = body.Error.Code
	}
	if decoded && len(body.Detail) > 0 {
		failure.Body = strings.TrimSpace(string(body.Detail))
	} else {
		failure.Body = strings.TrimSpace(string(raw))
	}
	if len(failure.Body) > 500 {
		failure.Body = failure.Body[:500]
	}
	var detail any
	_ = json.Unmarshal(body.Detail, &detail)
	switch detail := detail.(type) {
	case string:
		failure.Detail = strings.TrimSpace(detail)
	case map[string]any:
		message, _ := detail["message"].(string)
		failure.Detail = strings.TrimSpace(message)
	case nil:
		failure.Detail = strings.TrimSpace(body.Error.Message)
	}
	return failure
}

func (e *HTTPError) Error() string {
	if e.Challenge {
		return "ChatGPT's Cloudflare check blocked the bridge; retrying"
	}
	var message string
	switch e.Status {
	case 401:
		message = "ChatGPT authentication expired; reconnect in Beeper"
	case 429:
		message = "ChatGPT rate limit; delivery will retry after backoff"
	default:
		message = fmt.Sprintf("ChatGPT returned HTTP %d", e.Status)
	}
	if e.Detail != "" {
		message += ": " + e.Detail
	}
	return message
}

type routeMode uint8

const (
	routeNone routeMode = iota
	routeAttach
	routePrepare
	routeSend
)

type roomRoute struct {
	token     string
	expiresAt time.Time
	refreshAt time.Time
}

type Client struct {
	credentials        Credentials
	Identity           Identity
	tokenExpires       time.Time
	http               *http.Client
	rooms              map[string]bool
	routes             map[string]roomRoute
	routeGen           map[string]uint64
	mu                 sync.RWMutex
	authMu             sync.Mutex
	PersistCredentials func(Credentials) error
}

func New(c Credentials, transport http.RoundTripper) (*Client, error) {
	identity, err := c.Identity()
	if err != nil {
		return nil, err
	}
	return &Client{credentials: c, Identity: identity, tokenExpires: identity.Expires, http: &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, rooms: map[string]bool{}, routes: map[string]roomRoute{}, routeGen: map[string]uint64{}}, nil
}
func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	return c.doAt(ctx, "https://chatgpt.com/backend-api", method, path, body, out)
}
func (c *Client) doRoom(ctx context.Context, method, room, path string, mode routeMode, body, out any) error {
	return c.doAtRoom(ctx, "https://chatgpt.com/backend-api", method, room, path, mode, body, out)
}
func (c *Client) doAt(ctx context.Context, origin, method, path string, body, out any) error {
	return c.doAtRoom(ctx, origin, method, "", path, routeNone, body, out)
}
func (c *Client) doAtRoom(ctx context.Context, origin, method, room, path string, mode routeMode, body, out any) error {
	err := c.attempt(ctx, origin, method, room, path, mode, body, out)
	var httpErr *HTTPError
	if method != http.MethodGet || !errors.As(err, &httpErr) || httpErr.Status < http.StatusBadGateway || httpErr.Status > http.StatusGatewayTimeout {
		return err
	}
	timer := time.NewTimer(unavailableReadRetryDelay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return err
	case <-timer.C:
	}
	return c.attempt(ctx, origin, method, room, path, mode, body, out)
}
func (c *Client) expiresLocked() time.Time {
	if !c.tokenExpires.IsZero() {
		return c.tokenExpires
	}
	return c.Identity.Expires
}
func (c *Client) currentAccessToken() string {
	c.authMu.Lock()
	defer c.authMu.Unlock()
	return c.credentials.AccessToken
}
func (c *Client) ensureAccessToken(ctx context.Context) (string, error) {
	c.authMu.Lock()
	defer c.authMu.Unlock()
	if time.Until(c.expiresLocked()) < 5*time.Minute {
		if err := c.refresh(ctx); err != nil {
			return "", err
		}
	}
	return c.credentials.AccessToken, nil
}
func (c *Client) refreshAccessToken(ctx context.Context, failedToken string) (string, error) {
	c.authMu.Lock()
	defer c.authMu.Unlock()
	if c.credentials.AccessToken == failedToken {
		if err := c.refresh(ctx); err != nil {
			return "", err
		}
	}
	return c.credentials.AccessToken, nil
}
func (c *Client) attempt(ctx context.Context, origin, method, room, path string, mode routeMode, body, out any) error {
	token, err := c.ensureAccessToken(ctx)
	if err != nil {
		return err
	}
	err = c.requestRoom(ctx, method, origin+path, token, room, mode, body, out)
	var authError *HTTPError
	if errors.As(err, &authError) && authError.Status == 401 {
		token, err = c.refreshAccessToken(ctx, token)
		if err != nil {
			return err
		}
		err = c.requestRoom(ctx, method, origin+path, token, room, mode, body, out)
	}
	return err
}
func (c *Client) request(ctx context.Context, method, target, token string, body, out any) error {
	return c.requestRoom(ctx, method, target, token, "", routeNone, body, out)
}
func (c *Client) requestRoom(ctx context.Context, method, target, token, room string, mode routeMode, body, out any) error {
	var reader io.Reader
	contentType := "application/json"
	if raw, ok := body.(*multipartPayload); ok {
		reader = bytes.NewReader(raw.data)
		contentType = raw.contentType
	} else if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return errors.New("invalid provider request")
	}
	streamOut, isStream := out.(*openDownload)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("ChatGPT-Account-Id", c.Identity.Account)
	req.Header.Set("X-OpenAI-Expected-Account-Id", c.Identity.Account)
	var prepGen uint64
	if room != "" && mode != routeNone {
		route, gen := c.beginRouteRequest(room, mode)
		prepGen = gen
		if route != "" {
			req.Header.Set("X-OpenAI-Thread-Route", route)
		}
	}
	if !isStream {
		req.Header.Set("Content-Type", contentType)
	}
	req.Header.Set("User-Agent", "BeeperDotsBridge/0.1")
	if req.URL.Host == "codex-cloud-backend.chatgpt.com" {
		req.Header.Set("X-OpenAI-Product-Sku", "unknown")
	}
	httpClient := c.http
	if isStream {
		copied := *c.http
		copied.Timeout = 0
		httpClient = &copied
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		if room != "" && mode == routeSend {
			c.replaceThreadRoute(room, "")
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w; delivery may be unknown", ErrTransport)
	}
	closeBody := true
	defer func() {
		if closeBody {
			_ = resp.Body.Close()
		}
	}()
	if room != "" {
		switch mode {
		case routeSend:
			if resp.StatusCode != http.StatusUnauthorized {
				c.replaceThreadRoute(room, resp.Header.Get("X-OpenAI-Thread-Route"))
			}
		case routePrepare:
			if resp.StatusCode >= 200 && resp.StatusCode < 300 || resp.StatusCode == http.StatusConflict || resp.StatusCode == http.StatusServiceUnavailable {
				c.storePreparedRoute(room, prepGen, resp.Header.Get("X-OpenAI-Thread-Route"))
			}
		}
	}
	if isStream {
		if resp.StatusCode != http.StatusOK {
			return newHTTPError(resp)
		}
		closeBody = false
		streamOut.resp = resp
		return nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		failure := newHTTPError(resp)
		failure.PrimaryUnavailable = resp.StatusCode == http.StatusNotFound && req.URL.Path == "/backend-api/tbo/primary" && failure.Detail == "Not Found"
		return failure
	}
	if out == nil {
		return nil
	}
	limit := int64(maxResponseBytes)
	stream, streamed := out.(jsonStreamDecoder)
	if streamed {
		limit = maxStreamedResponseBytes
	}
	tracked := &bodyReadTracker{r: resp.Body}
	limited := &io.LimitedReader{R: tracked, N: limit}
	dec := json.NewDecoder(limited)
	if streamed {
		err = stream.decodeJSONStream(dec)
	} else {
		err = dec.Decode(out)
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if tracked.err != nil {
			return fmt.Errorf("%w; delivery may be unknown", ErrTransport)
		}
		truncated := false
		if limited.N == 0 {
			var next [1]byte
			n, probeErr := resp.Body.Read(next[:])
			if n > 0 {
				truncated = true
			} else if probeErr != nil && !errors.Is(probeErr, io.EOF) {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return fmt.Errorf("%w; delivery may be unknown", ErrTransport)
			}
		}
		return newSchemaError(resp, limited, limit, truncated, err)
	}
	return nil
}

type bodyReadTracker struct {
	r   io.Reader
	err error
}

func (b *bodyReadTracker) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if err != nil && !errors.Is(err, io.EOF) && b.err == nil {
		b.err = err
	}
	return n, err
}

const (
	maxResponseBytes          = 4 << 20
	maxStreamedResponseBytes  = 64 << 20
	unavailableReadRetryDelay = time.Second
	routeRefreshLead          = time.Minute
	fallbackRouteTTL          = 5 * time.Minute
	maxThreadRouteLen         = 1024
	maxUnixSeconds            = 1e11
)

func IsPreparePath(path string) bool {
	return strings.HasPrefix(path, "/backend-api/messaging/rooms/") && strings.HasSuffix(path, "/aeon/prepare")
}

func parseJWTUnixSeconds(claims map[string]json.RawMessage, key string) int64 {
	raw, ok := claims[key]
	if !ok {
		return 0
	}
	var sec int64
	if err := json.Unmarshal(raw, &sec); err != nil || sec <= 0 || sec > maxUnixSeconds {
		return 0
	}
	return sec
}

func parseThreadRoute(token string, now time.Time) (roomRoute, bool) {
	if token == "" || len(token) > maxThreadRouteLen || strings.ContainsAny(token, "\r\n") {
		return roomRoute{}, false
	}
	expiresAt := now.Add(fallbackRouteTTL)
	refreshAt := expiresAt.Add(-routeRefreshLead)
	if parts := strings.Split(token, "."); len(parts) >= 2 {
		if raw, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil {
			var claims map[string]json.RawMessage
			if json.Unmarshal(raw, &claims) == nil {
				exp := parseJWTUnixSeconds(claims, "exp")
				prepExp := parseJWTUnixSeconds(claims, "prepared_context_expires_at")
				effectiveExp := exp
				if prepExp > 0 && (effectiveExp == 0 || prepExp < effectiveExp) {
					effectiveExp = prepExp
				}
				if effectiveExp > 0 {
					expiresAt = time.Unix(effectiveExp, 0)
				}
				if prepExp > 0 {
					refreshAt = expiresAt.Add(-routeRefreshLead)
				} else if expiresAt.Before(now.Add(fallbackRouteTTL)) {
					refreshAt = expiresAt.Add(-routeRefreshLead)
				}
			}
		}
	}
	if !now.Before(expiresAt) {
		return roomRoute{}, false
	}
	return roomRoute{token: token, expiresAt: expiresAt, refreshAt: refreshAt}, true
}

func (c *Client) beginRouteRequest(room string, mode routeMode) (string, uint64) {
	now := time.Now()
	if mode == routeSend {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.routeGen == nil {
			c.routeGen = map[string]uint64{}
		}
		c.routeGen[room]++
		gen := c.routeGen[room]
		if route, ok := c.routes[room]; ok && now.Before(route.expiresAt) {
			return route.token, gen
		}
		return "", gen
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	gen := c.routeGen[room]
	if route, ok := c.routes[room]; ok && now.Before(route.expiresAt) {
		return route.token, gen
	}
	return "", gen
}

func (c *Client) RouteRefreshDelay(room string) time.Duration {
	c.mu.RLock()
	defer c.mu.RUnlock()
	route, ok := c.routes[room]
	if !ok {
		return 0
	}
	if wait := time.Until(route.refreshAt); wait > 0 {
		return wait
	}
	return 0
}

func (c *Client) HasFreshRoute(room string) bool {
	return c.RouteRefreshDelay(room) > 0
}

func (c *Client) replaceThreadRoute(room, token string) {
	route, ok := parseThreadRoute(token, time.Now())
	c.mu.Lock()
	if c.routeGen == nil {
		c.routeGen = map[string]uint64{}
	}
	c.routeGen[room]++
	if !ok {
		delete(c.routes, room)
	} else {
		if c.routes == nil {
			c.routes = map[string]roomRoute{}
		}
		c.routes[room] = route
	}
	c.mu.Unlock()
}

func (c *Client) storePreparedRoute(room string, expectedGen uint64, token string) {
	route, ok := parseThreadRoute(token, time.Now())
	if !ok {
		return
	}
	c.mu.Lock()
	if c.routeGen[room] == expectedGen {
		if c.routes == nil {
			c.routes = map[string]roomRoute{}
		}
		c.routes[room] = route
	}
	c.mu.Unlock()
}

func (c *Client) PrepareRoom(ctx context.Context, room string) error {
	c.mu.RLock()
	verified := c.rooms[room]
	c.mu.RUnlock()
	if !verified {
		return errors.New("refusing unverified Dot room")
	}
	if c.HasFreshRoute(room) {
		return nil
	}
	err := c.doRoom(ctx, http.MethodPost, room, "/messaging/rooms/"+url.PathEscape(room)+"/aeon/prepare", routePrepare, nil, nil)
	var httpErr *HTTPError
	if errors.As(err, &httpErr) && (httpErr.Status == http.StatusConflict || httpErr.Status == http.StatusServiceUnavailable) {
		return nil
	}
	return err
}

type SchemaError struct {
	Path          string
	Status        int
	ContentLength int64
	BytesRead     int64
	Truncated     bool
	Cause         string
	Field         string
	Offset        int64
}

func (e *SchemaError) Error() string {
	return "unexpected ChatGPT response schema"
}

func newSchemaError(resp *http.Response, limited *io.LimitedReader, limit int64, truncated bool, err error) *SchemaError {
	failure := &SchemaError{
		Path:          resp.Request.URL.Path,
		Status:        resp.StatusCode,
		ContentLength: resp.ContentLength,
		BytesRead:     limit - limited.N,
		Truncated:     truncated,
	}
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syntaxErr):
		failure.Cause, failure.Offset = "syntax", syntaxErr.Offset
	case errors.As(err, &typeErr):
		failure.Cause, failure.Field, failure.Offset = "type "+typeErr.Value, typeErr.Field, typeErr.Offset
	case errors.Is(err, io.ErrUnexpectedEOF):
		failure.Cause = "unexpected eof"
	case errors.Is(err, io.EOF):
		failure.Cause = "empty body"
	default:
		failure.Cause = fmt.Sprintf("%T", err)
	}
	return failure
}
func (c *Client) Credentials() Credentials {
	c.authMu.Lock()
	defer c.authMu.Unlock()
	return c.credentials
}
func (c *Client) Refresh(ctx context.Context) error {
	c.authMu.Lock()
	defer c.authMu.Unlock()
	return c.refresh(ctx)
}
func (c *Client) refresh(ctx context.Context) error {
	if c.credentials.SessionToken == "" {
		return &HTTPError{Status: 401}
	}
	req, err := http.NewRequestWithContext(ctx, "GET", "https://chatgpt.com/api/auth/session?refresh=true&reason=token_expired", nil)
	if err != nil {
		return errors.New("cannot prepare ChatGPT renewal")
	}
	req.Header.Set("Authorization", "Bearer "+c.credentials.AccessToken)
	if current, err := c.credentials.Identity(); err == nil && current.Issued.Unix() > 0 {
		req.Header.Set("X-OpenAI-Failed-Access-Token-Iat", strconv.FormatInt(current.Issued.Unix(), 10))
	}
	req.Header.Set("User-Agent", "BeeperDotsBridge/0.1")
	req.AddCookie(&http.Cookie{Name: "__Secure-next-auth.session-token", Value: c.credentials.SessionToken})
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w during session renewal; retry when the connection is restored", ErrTransport)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("renewing the ChatGPT session: %w", newHTTPError(resp))
	}
	var session struct {
		Access  string `json:"accessToken"`
		Session string `json:"sessionToken"`
	}
	tracked := &bodyReadTracker{r: resp.Body}
	if err := json.NewDecoder(io.LimitReader(tracked, 65536)).Decode(&session); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if tracked.err != nil {
			return fmt.Errorf("%w during session renewal; retry when the connection is restored", ErrTransport)
		}
		return errors.New("unexpected ChatGPT session renewal response; retrying")
	}
	if session.Access == "" || session.Session == "" {
		return &HTTPError{Status: 401}
	}
	updated := Credentials{AccessToken: session.Access, SessionToken: session.Session}
	identity, err := updated.Identity()
	if err != nil {
		return &RenewalError{Unreadable: true}
	}
	sameValidToken := identity.Account == c.Identity.Account && identity.User == c.Identity.User && time.Until(identity.Expires) > 0 &&
		(session.Access == c.credentials.AccessToken || !identity.Expires.After(c.expiresLocked()))
	if !sameValidToken && (identity.Account != c.Identity.Account || identity.User != c.Identity.User || time.Until(identity.Expires) < time.Minute) {
		return &RenewalError{
			AccountChanged: identity.Account != c.Identity.Account,
			UserChanged:    identity.User != c.Identity.User,
			ExpiresIn:      time.Until(identity.Expires),
		}
	}
	if c.PersistCredentials != nil {
		if err = c.PersistCredentials(updated); err != nil {
			return errors.New("could not persist renewed ChatGPT credentials; connector remains disconnected")
		}
	}
	c.credentials = updated
	c.tokenExpires = identity.Expires
	return nil
}
func (c *Client) Discover(ctx context.Context) ([]Profile, error) {
	var primary struct {
		Selection *struct {
			Thread    string `json:"thread_id"`
			Aeon      string `json:"aeon_id"`
			Room      string `json:"messaging_room_id"`
			Available bool   `json:"available"`
		} `json:"selection"`
	}
	if err := c.do(ctx, "GET", "/tbo/primary", nil, &primary); err != nil {
		return nil, fmt.Errorf("finding the primary Dot: %w", err)
	}
	if primary.Selection == nil || !primary.Selection.Available {
		return nil, ErrNoPrimaryDot
	}
	s := primary.Selection
	var p Profile
	if s.Thread == "" || s.Room == "" || s.Aeon == "" {
		return nil, errors.New("primary Dot has incomplete identity")
	}
	if err := c.do(ctx, "GET", "/tbo/by-thread/"+url.PathEscape(s.Thread), nil, &p); err != nil {
		return nil, fmt.Errorf("loading the Dot profile: %w", err)
	}
	if p.Status != "active" || p.ID != s.Aeon || p.Room != s.Room || (p.Thread != "" && p.Thread != s.Thread) {
		return nil, errors.New("Dot profile identity mismatch")
	}
	return []Profile{p}, nil
}
func (c *Client) Verify(ctx context.Context, p Profile) (*Room, error) {
	var r Room
	if err := c.doRoom(ctx, "GET", p.Room, "/messaging/rooms/"+url.PathEscape(p.Room), routeAttach, nil, &r); err != nil {
		return nil, fmt.Errorf("verifying the Dot room: %w", err)
	}
	if r.Type != "DM" || r.Source != "chatgpt:messaging" || r.ID != p.Room || r.Aeon != p.ID {
		return nil, errors.New("room is not the discovered Dot room")
	}
	found := false
	for _, m := range r.Members {
		if m.Aeon == p.ID && m.ID != "" {
			found = true
		}
	}
	if !found {
		return nil, errors.New("Dot room has no verified Dot member")
	}
	c.mu.Lock()
	c.rooms[p.Room] = true
	c.mu.Unlock()
	return &r, nil
}
func (c *Client) LoadLatest(ctx context.Context, r *Room) error {
	if len(r.Latest) > 0 {
		return nil
	}
	var baseline struct {
		Items []struct {
			ID      string    `json:"id"`
			Created time.Time `json:"created_at"`
		} `json:"items"`
	}
	if err := c.doRoom(ctx, "GET", r.ID, "/messaging/rooms/"+url.PathEscape(r.ID)+"/messages?limit=1", routeAttach, nil, &baseline); err != nil {
		return fmt.Errorf("reading the Dot message baseline: %w", err)
	}
	r.Latest = baseline.Items
	return nil
}
func (c *Client) Messages(ctx context.Context, room, after string) (*Page, error) {
	return c.messagesPage(ctx, room, "after", after, 32)
}
func (c *Client) MessagesBefore(ctx context.Context, room, before string, limit int) (*Page, error) {
	return c.messagesPage(ctx, room, "before", before, limit)
}
func (c *Client) messagesPage(ctx context.Context, room, cursorKey, cursor string, limit int) (*Page, error) {
	c.mu.RLock()
	verified := c.rooms[room]
	c.mu.RUnlock()
	if !verified {
		return nil, errors.New("refusing unverified Dot room")
	}
	if limit <= 0 || limit > 32 {
		limit = 32
	}
	query := url.Values{"limit": {strconv.Itoa(limit)}}
	if cursor != "" {
		query.Set(cursorKey, cursor)
	}
	var page Page
	err := c.doRoom(ctx, "GET", room, "/messaging/rooms/"+url.PathEscape(room)+"/messages?"+query.Encode(), routeAttach, nil, &page)
	return &page, err
}
func (c *Client) Send(ctx context.Context, room, text, requestID string, attachments []FileReference, replyTo string) (*Message, error) {
	c.mu.RLock()
	verified := c.rooms[room]
	c.mu.RUnlock()
	if !verified {
		return nil, errors.New("refusing unverified Dot room")
	}
	body := struct {
		Content struct {
			Text        string          `json:"text"`
			Attachments []FileReference `json:"attachments,omitempty"`
		} `json:"content"`
		Request     string       `json:"request_id"`
		Idempotency string       `json:"idempotency_token"`
		ReplyTo     *ReplyTarget `json:"reply_to,omitempty"`
	}{Request: requestID, Idempotency: requestID}
	body.Content.Text = text
	body.Content.Attachments = attachments
	if replyTo != "" {
		body.ReplyTo = &ReplyTarget{MessageID: replyTo}
	}
	var m Message
	err := c.doRoom(ctx, "POST", room, "/messaging/rooms/"+url.PathEscape(room)+"/messages", routeSend, body, &m)
	if err == nil && (m.ID == "" || m.RequestID != requestID) {
		err = errors.New("send response missing matching remote message identity; delivery unknown")
	}
	return &m, err
}
