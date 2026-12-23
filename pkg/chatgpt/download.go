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

const MaxDownloadSize = 20 << 20

var (
	errDownloadTooLarge    = errors.New("file exceeds the bridge-local 20 MiB limit")
	errDownloadInterrupted = errors.New("attachment download interrupted")
)

type rawDownload struct {
	limit int64
	data  []byte
}

type AttachmentUnavailableError struct {
	Reason     string
	Host       string
	PathPrefix string
	Status     int
}

func (e *AttachmentUnavailableError) Error() string { return e.Reason }

type AttachmentStorageError struct {
	Reason   string
	Status   int
	NotReady bool
}

func (e *AttachmentStorageError) Error() string { return e.Reason }

type FileData struct {
	Name   string
	MIME   string
	Data   []byte
	Width  int
	Height int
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

func (c *Client) DownloadAttachment(ctx context.Context, room, fileID string) (*FileData, error) {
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
	var data []byte
	switch {
	case isEstuaryContentURL(u):
		apiPath := strings.TrimPrefix(u.Path, "/backend-api")
		if u.RawQuery != "" {
			apiPath += "?" + u.RawQuery
		}
		dl := rawDownload{limit: MaxDownloadSize}
		if err = c.do(ctx, http.MethodGet, apiPath, nil, &dl); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if errors.Is(err, errDownloadTooLarge) {
				return nil, &AttachmentUnavailableError{Reason: errDownloadTooLarge.Error(), Host: host, PathPrefix: "/backend-api/estuary"}
			}
			if errors.Is(err, errDownloadInterrupted) {
				return nil, &AttachmentStorageError{Reason: errDownloadInterrupted.Error()}
			}
			var httpErr *HTTPError
			if errors.As(err, &httpErr) {
				if httpErr.Path == "/api/auth/session" {
					return nil, err
				}
				if httpErr.Status == http.StatusNotFound || httpErr.Status == http.StatusGone {
					return nil, &AttachmentUnavailableError{Reason: "ChatGPT no longer provides this file", Host: host, PathPrefix: "/backend-api/estuary", Status: httpErr.Status}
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
		data = dl.data
	case len(host) > len(".oaiusercontent.com") && strings.HasSuffix(host, ".oaiusercontent.com"):
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, errors.New("invalid attachment download request")
		}
		req.Header.Set("User-Agent", "BeeperDotsBridge/0.1")
		storage := *c.http
		storage.Timeout = 0
		resp, err := storage.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, &AttachmentStorageError{Reason: "attachment storage download failed"}
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
			return nil, &AttachmentUnavailableError{Reason: "ChatGPT no longer provides this file", Host: host, Status: resp.StatusCode}
		}
		if resp.StatusCode != http.StatusOK {
			return nil, &AttachmentStorageError{Reason: fmt.Sprintf("attachment storage denied the download (HTTP %d)", resp.StatusCode), Status: resp.StatusCode}
		}
		if resp.ContentLength > MaxDownloadSize {
			return nil, &AttachmentUnavailableError{Reason: errDownloadTooLarge.Error(), Host: host}
		}
		data, err = io.ReadAll(io.LimitReader(resp.Body, MaxDownloadSize+1))
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, &AttachmentStorageError{Reason: errDownloadInterrupted.Error()}
		}
		if len(data) > MaxDownloadSize {
			return nil, &AttachmentUnavailableError{Reason: errDownloadTooLarge.Error(), Host: host}
		}
	default:
		return nil, &AttachmentUnavailableError{Reason: "unsupported attachment storage origin", Host: host, PathPrefix: chatgptPathPrefix(u)}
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
	mimeType, _, err := mime.ParseMediaType(metadata.MIME)
	if err != nil || mimeType == "" || mimeType == "application/octet-stream" || mimeType == "application/zip" {
		mimeType, _, _ = mime.ParseMediaType(mimetype.Detect(data).String())
		if mimeType == "application/octet-stream" {
			if extensionType := mime.TypeByExtension(strings.ToLower(path.Ext(name))); extensionType != "" {
				mimeType, _, _ = mime.ParseMediaType(extensionType)
			}
		}
	}
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	file := &FileData{Name: name, MIME: mimeType, Data: data}
	if config, _, err := image.DecodeConfig(bytes.NewReader(data)); err == nil && config.Width > 0 && config.Height > 0 {
		file.Width, file.Height = config.Width, config.Height
	}
	return file, nil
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
