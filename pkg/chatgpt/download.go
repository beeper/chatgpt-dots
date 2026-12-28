package chatgpt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"io"
	"mime"
	"net/http"
	"net/url"
	"path"
	"strings"
	"unicode/utf8"

	"github.com/gabriel-vasile/mimetype"
)

type openDownload struct {
	resp *http.Response
}

type AttachmentUnavailableError struct {
	Reason     string
	Host       string
	PathPrefix string
	Status     int
	Size       int64
	Limit      int64
}

func (e *AttachmentUnavailableError) Error() string { return e.Reason }

type AttachmentStorageError struct {
	Reason   string
	Status   int
	NotReady bool
	Err      error
}

func (e *AttachmentStorageError) Error() string { return e.Reason }
func (e *AttachmentStorageError) Unwrap() error { return e.Err }

type FileData struct {
	MIME   string
	Data   []byte
	Width  int
	Height int
}

type AttachmentStream struct {
	Name          string
	MIME          string
	ContentLength int64
	Host          string
	PathPrefix    string
	maxSize       int64
	read          int64
	body          io.ReadCloser
}

func tooLargeAttachmentError(host, pathPrefix string, size, limit int64) *AttachmentUnavailableError {
	return &AttachmentUnavailableError{
		Reason:     "file exceeds the Matrix media limit",
		Host:       host,
		PathPrefix: pathPrefix,
		Size:       max(0, size),
		Limit:      limit,
	}
}

func (s *AttachmentStream) Read(p []byte) (int, error) {
	if s.read > s.maxSize {
		return 0, tooLargeAttachmentError(s.Host, s.PathPrefix, s.ContentLength, s.maxSize)
	}
	remaining := s.maxSize - s.read
	if int64(len(p))-1 > remaining {
		p = p[:remaining+1]
	}
	n, err := s.body.Read(p)
	if n > 0 {
		s.read += int64(n)
		if s.read > s.maxSize {
			return 0, tooLargeAttachmentError(s.Host, s.PathPrefix, s.ContentLength, s.maxSize)
		}
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return n, &AttachmentStorageError{Reason: "attachment download interrupted", Err: err}
	}
	return n, err
}

func (s *AttachmentStream) Close() error {
	return s.body.Close()
}

func chatgptPathPrefix(u *url.URL) string {
	if u == nil || strings.ToLower(u.Hostname()) != "chatgpt.com" {
		return ""
	}
	var segments []string
	for segment := range strings.SplitSeq(u.Path, "/") {
		if segment == "" {
			continue
		}
		segments = append(segments, segment)
		if len(segments) == 1 && segment != "backend-api" && segment != "api" {
			break
		}
		if len(segments) == 2 {
			break
		}
	}
	if len(segments) == 0 {
		return "/"
	}
	return "/" + strings.Join(segments, "/")
}

func isEstuaryContentURL(u *url.URL) bool {
	return strings.ToLower(u.Hostname()) == "chatgpt.com" &&
		u.RawPath == "" &&
		(u.Path == "/backend-api/estuary/content" || u.Path == "/backend-api/estuary/content/")
}

func DetectAttachmentMIME(declaredMIME, name string, head []byte) string {
	mimeType, _, err := mime.ParseMediaType(declaredMIME)
	if err != nil || mimeType == "" || mimeType == "application/octet-stream" || mimeType == "application/zip" {
		mimeType, _, _ = mime.ParseMediaType(mimetype.Detect(head).String())
		if mimeType == "application/octet-stream" {
			if extensionType := mime.TypeByExtension(strings.ToLower(path.Ext(name))); extensionType != "" {
				mimeType, _, _ = mime.ParseMediaType(extensionType)
			}
		}
	}
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	return mimeType
}

func (c *Client) OpenAttachment(ctx context.Context, room, fileID string, maxSize int64) (*AttachmentStream, error) {
	if maxSize <= 0 {
		return nil, errors.New("invalid attachment size limit")
	}
	c.mu.RLock()
	verified := c.rooms[room]
	c.mu.RUnlock()
	if !verified || fileID == "" {
		return nil, errors.New("refusing attachment from unverified Dot room or missing file identity")
	}
	var metadata struct {
		ID     string `json:"id"`
		FileID string `json:"file_id"`
		URL    string `json:"download_url"`
		Name   string `json:"name"`
		MIME   string `json:"mime_type"`
	}
	if err := c.do(ctx, "GET", "/messaging/rooms/"+url.PathEscape(room)+"/files/"+url.PathEscape(fileID), nil, &metadata); err != nil {
		var httpErr *HTTPError
		if errors.As(err, &httpErr) && httpErr.Path != "/api/auth/session" && (httpErr.Status == http.StatusNotFound || httpErr.Status == http.StatusGone) {
			return nil, &AttachmentUnavailableError{Reason: "ChatGPT no longer provides this file", Host: "chatgpt.com", PathPrefix: "/backend-api/messaging", Status: httpErr.Status}
		}
		if errors.Is(err, ErrTransport) || errors.As(err, &httpErr) && (httpErr.Status >= 500 || httpErr.Status == http.StatusTooManyRequests) {
			return nil, &AttachmentStorageError{Reason: "attachment lookup failed: " + err.Error()}
		}
		return nil, err
	}
	if (metadata.ID != "" && metadata.ID != fileID) || (metadata.FileID != "" && metadata.FileID != fileID) {
		return nil, errors.New("attachment metadata identity mismatch")
	}
	if metadata.URL == "" {
		return nil, &AttachmentStorageError{Reason: "ChatGPT attachment download is not ready", NotReady: true}
	}
	u, err := url.Parse(metadata.URL)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Port() != "" || u.Fragment != "" {
		var host, prefix string
		if u != nil {
			host, prefix = u.Hostname(), chatgptPathPrefix(u)
		}
		return nil, &AttachmentUnavailableError{Reason: "unsupported attachment storage origin", Host: host, PathPrefix: prefix}
	}
	host := strings.ToLower(u.Hostname())
	var resp *http.Response
	var pathPrefix string
	switch {
	case isEstuaryContentURL(u):
		pathPrefix = "/backend-api/estuary"
		apiPath := strings.TrimPrefix(u.Path, "/backend-api")
		if u.RawQuery != "" {
			apiPath += "?" + u.RawQuery
		}
		var dl openDownload
		if err = c.do(ctx, http.MethodGet, apiPath, nil, &dl); err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return nil, ctx.Err()
			}
			var httpErr *HTTPError
			if errors.As(err, &httpErr) {
				if httpErr.Path == "/api/auth/session" {
					return nil, err
				}
				if httpErr.Status == http.StatusNotFound || httpErr.Status == http.StatusGone {
					return nil, &AttachmentUnavailableError{Reason: "ChatGPT no longer provides this file", Host: host, PathPrefix: pathPrefix, Status: httpErr.Status}
				}
				if httpErr.Status == http.StatusUnauthorized || (httpErr.Status == http.StatusPaymentRequired && httpErr.Code == "deactivated_workspace") || httpErr.Challenge {
					return nil, err
				}
				return nil, &AttachmentStorageError{Reason: fmt.Sprintf("attachment storage denied the download (HTTP %d)", httpErr.Status), Status: httpErr.Status}
			}
			var renewalErr *RenewalError
			if errors.As(err, &renewalErr) {
				return nil, err
			}
			return nil, &AttachmentStorageError{Reason: "attachment storage download failed"}
		}
		resp = dl.resp
	case len(host) > len(".oaiusercontent.com") && strings.HasSuffix(host, ".oaiusercontent.com"):
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, errors.New("invalid attachment download request")
		}
		req.Header.Set("User-Agent", "BeeperDotsBridge/0.1")
		storage := *c.http
		storage.Timeout = 0
		resp, err = storage.Do(req)
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return nil, ctx.Err()
			}
			return nil, &AttachmentStorageError{Reason: "attachment storage download failed"}
		}
		if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
			_ = resp.Body.Close()
			return nil, &AttachmentUnavailableError{Reason: "ChatGPT no longer provides this file", Host: host, Status: resp.StatusCode}
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			return nil, &AttachmentStorageError{Reason: fmt.Sprintf("attachment storage denied the download (HTTP %d)", resp.StatusCode), Status: resp.StatusCode}
		}
	default:
		return nil, &AttachmentUnavailableError{Reason: "unsupported attachment storage origin", Host: host, PathPrefix: chatgptPathPrefix(u)}
	}
	if resp.ContentLength > maxSize {
		_ = resp.Body.Close()
		return nil, tooLargeAttachmentError(host, pathPrefix, resp.ContentLength, maxSize)
	}
	name := strings.Map(func(r rune) rune {
		if r < 32 || r == 127 || r == '/' || r == '\\' {
			return '_'
		}
		return r
	}, metadata.Name)
	if name == "" || name == "." || name == ".." {
		name = "attachment"
	}
	if len(name) > 255 {
		name = name[:255]
		for !utf8.ValidString(name) {
			name = name[:len(name)-1]
		}
	}
	return &AttachmentStream{
		Name:          name,
		MIME:          metadata.MIME,
		ContentLength: resp.ContentLength,
		Host:          host,
		PathPrefix:    pathPrefix,
		maxSize:       maxSize,
		body:          resp.Body,
	}, nil
}

func (c *Client) LinkThumbnail(ctx context.Context, thumbnailURL string) (*FileData, error) {
	u, err := url.Parse(thumbnailURL)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Port() != "" || !(u.Hostname() == "images.openai.com" || strings.HasSuffix(u.Hostname(), ".oaiusercontent.com")) {
		return nil, errors.New("link preview image uses an unsupported origin")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, errors.New("invalid link preview image request")
	}
	req.Header.Set("User-Agent", "BeeperDotsBridge/0.1")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, errors.New("link preview image download failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("link preview image download returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, (4<<20)+1))
	if err != nil || len(data) > 4<<20 {
		return nil, errors.New("link preview image exceeds the supported download size")
	}
	mimeType, _, _ := mime.ParseMediaType(mimetype.Detect(data).String())
	if !strings.HasPrefix(mimeType, "image/") {
		return nil, errors.New("link preview image is not an image")
	}
	file := &FileData{MIME: mimeType, Data: data}
	if config, _, err := image.DecodeConfig(bytes.NewReader(data)); err == nil && config.Width > 0 && config.Height > 0 {
		file.Width, file.Height = config.Width, config.Height
	}
	return file, nil
}
