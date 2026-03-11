package qq

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tencent-connect/botgo"
	"github.com/tencent-connect/botgo/dto"
	"github.com/tencent-connect/botgo/event"
	"github.com/tencent-connect/botgo/openapi"
	"github.com/tencent-connect/botgo/token"
	"golang.org/x/oauth2"
	"golang.org/x/text/unicode/norm"

	"github.com/sipeed/picoclaw/pkg/bus"
	"github.com/sipeed/picoclaw/pkg/channels"
	"github.com/sipeed/picoclaw/pkg/config"
	"github.com/sipeed/picoclaw/pkg/identity"
	"github.com/sipeed/picoclaw/pkg/logger"
	"github.com/sipeed/picoclaw/pkg/media"
)

const (
	dedupTTL      = 5 * time.Minute
	dedupInterval = 60 * time.Second
	dedupMaxSize  = 10000 // hard cap on dedup map entries
	typingResend  = 8 * time.Second
	typingSeconds = 10
)

type QQChannel struct {
	*channels.BaseChannel
	config         config.QQConfig
	api            openapi.OpenAPI
	tokenSource    oauth2.TokenSource
	ctx            context.Context
	cancel         context.CancelFunc
	sessionManager botgo.SessionManager
	workspacePath  string // workspace directory for saving attachments

	// Chat routing: track whether a chatID is group or direct.
	chatType sync.Map // chatID → "group" | "direct"

	// Passive reply: store last inbound message ID per chat.
	lastMsgID sync.Map // chatID → string

	// msg_seq: per-chat atomic counter for multi-part replies.
	msgSeqCounters sync.Map // chatID → *atomic.Uint64

	// Time-based dedup replacing the unbounded map.
	dedup   map[string]time.Time
	muDedup sync.Mutex

	// done is closed on Stop to shut down the dedup janitor.
	done     chan struct{}
	stopOnce sync.Once
}

func NewQQChannel(cfg config.QQConfig, messageBus *bus.MessageBus, workspacePath string) (*QQChannel, error) {
	base := channels.NewBaseChannel("qq", cfg, messageBus, cfg.AllowFrom,
		channels.WithMaxMessageLength(cfg.MaxMessageLength),
		channels.WithGroupTrigger(cfg.GroupTrigger),
		channels.WithReasoningChannelID(cfg.ReasoningChannelID),
	)

	return &QQChannel{
		BaseChannel:   base,
		config:        cfg,
		workspacePath: workspacePath,
		dedup:         make(map[string]time.Time),
		done:          make(chan struct{}),
	}, nil
}

func (c *QQChannel) Start(ctx context.Context) error {
	if c.config.AppID == "" || c.config.AppSecret == "" {
		return fmt.Errorf("QQ app_id and app_secret not configured")
	}

	logger.InfoC("qq", "Starting QQ bot (WebSocket mode)")

	// Reinitialize shutdown signal for clean restart.
	c.done = make(chan struct{})
	c.stopOnce = sync.Once{}

	// create token source
	credentials := &token.QQBotCredentials{
		AppID:     c.config.AppID,
		AppSecret: c.config.AppSecret,
	}
	c.tokenSource = token.NewQQBotTokenSource(credentials)

	// create child context
	c.ctx, c.cancel = context.WithCancel(ctx)

	// start auto-refresh token goroutine
	if err := token.StartRefreshAccessToken(c.ctx, c.tokenSource); err != nil {
		return fmt.Errorf("failed to start token refresh: %w", err)
	}

	// initialize OpenAPI client
	c.api = botgo.NewOpenAPI(c.config.AppID, c.tokenSource).WithTimeout(5 * time.Second)

	// register event handlers
	intent := event.RegisterHandlers(
		c.handleC2CMessage(),
		c.handleGroupATMessage(),
	)

	// get WebSocket endpoint
	wsInfo, err := c.api.WS(c.ctx, nil, "")
	if err != nil {
		return fmt.Errorf("failed to get websocket info: %w", err)
	}

	logger.InfoCF("qq", "Got WebSocket info", map[string]any{
		"shards": wsInfo.Shards,
	})

	// create and save sessionManager
	c.sessionManager = botgo.NewSessionManager()

	// start WebSocket connection in goroutine to avoid blocking
	go func() {
		if err := c.sessionManager.Start(wsInfo, c.tokenSource, &intent); err != nil {
			logger.ErrorCF("qq", "WebSocket session error", map[string]any{
				"error": err.Error(),
			})
			c.SetRunning(false)
		}
	}()

	// start dedup janitor goroutine
	go c.dedupJanitor()

	// Pre-register reasoning_channel_id as group chat if configured,
	// so outbound-only destinations are routed correctly.
	if c.config.ReasoningChannelID != "" {
		c.chatType.Store(c.config.ReasoningChannelID, "group")
	}

	c.SetRunning(true)
	logger.InfoC("qq", "QQ bot started successfully")

	return nil
}

func (c *QQChannel) Stop(ctx context.Context) error {
	logger.InfoC("qq", "Stopping QQ bot")
	c.SetRunning(false)

	// Signal the dedup janitor to stop (idempotent).
	c.stopOnce.Do(func() { close(c.done) })

	if c.cancel != nil {
		c.cancel()
	}

	return nil
}

// getChatKind returns the chat type for a given chatID ("group" or "direct").
// Unknown chatIDs default to "group" and log a warning, since QQ group IDs are
// more common as outbound-only destinations (e.g. reasoning_channel_id).
func (c *QQChannel) getChatKind(chatID string) string {
	if v, ok := c.chatType.Load(chatID); ok {
		if k, ok := v.(string); ok {
			return k
		}
	}
	logger.DebugCF("qq", "Unknown chat type for chatID, defaulting to group", map[string]any{
		"chat_id": chatID,
	})
	return "group"
}

func (c *QQChannel) Send(ctx context.Context, msg bus.OutboundMessage) error {
	if !c.IsRunning() {
		return channels.ErrNotRunning
	}

	chatKind := c.getChatKind(msg.ChatID)

	// Build message with content.
	msgToCreate := &dto.MessageToCreate{
		Content: msg.Content,
		MsgType: dto.TextMsg,
	}

	// Use Markdown message type if enabled in config.
	if c.config.SendMarkdown {
		msgToCreate.MsgType = dto.MarkdownMsg
		msgToCreate.Markdown = &dto.Markdown{
			Content: msg.Content,
		}
		// Clear plain content to avoid sending duplicate text.
		msgToCreate.Content = ""
	}

	// Attach passive reply msg_id and msg_seq if available.
	if v, ok := c.lastMsgID.Load(msg.ChatID); ok {
		if msgID, ok := v.(string); ok && msgID != "" {
			msgToCreate.MsgID = msgID

			// Increment msg_seq atomically for multi-part replies.
			if counterVal, ok := c.msgSeqCounters.Load(msg.ChatID); ok {
				if counter, ok := counterVal.(*atomic.Uint64); ok {
					seq := counter.Add(1)
					msgToCreate.MsgSeq = uint32(seq)
				}
			}
		}
	}

	// Sanitize URLs in group messages to avoid QQ's URL blacklist rejection.
	if chatKind == "group" {
		if msgToCreate.Content != "" {
			msgToCreate.Content = sanitizeURLs(msgToCreate.Content)
		}
		if msgToCreate.Markdown != nil && msgToCreate.Markdown.Content != "" {
			msgToCreate.Markdown.Content = sanitizeURLs(msgToCreate.Markdown.Content)
		}
	}

	// Route to group or C2C.
	var err error
	if chatKind == "group" {
		_, err = c.api.PostGroupMessage(ctx, msg.ChatID, msgToCreate)
	} else {
		_, err = c.api.PostC2CMessage(ctx, msg.ChatID, msgToCreate)
	}

	if err != nil {
		logger.ErrorCF("qq", "Failed to send message", map[string]any{
			"chat_id":   msg.ChatID,
			"chat_kind": chatKind,
			"error":     err.Error(),
		})
		return fmt.Errorf("qq send: %w", channels.ErrTemporary)
	}

	return nil
}

// StartTyping implements channels.TypingCapable.
// It sends an InputNotify (msg_type=6) immediately and re-sends every 8 seconds.
// The returned stop function is idempotent and cancels the goroutine.
func (c *QQChannel) StartTyping(ctx context.Context, chatID string) (func(), error) {
	// We need a stored msg_id for passive InputNotify; skip if none available.
	v, ok := c.lastMsgID.Load(chatID)
	if !ok {
		return func() {}, nil
	}
	msgID, ok := v.(string)
	if !ok || msgID == "" {
		return func() {}, nil
	}

	chatKind := c.getChatKind(chatID)

	sendTyping := func(sendCtx context.Context) {
		typingMsg := &dto.MessageToCreate{
			MsgType: dto.InputNotifyMsg,
			MsgID:   msgID,
			InputNotify: &dto.InputNotify{
				InputType:   1,
				InputSecond: typingSeconds,
			},
		}

		var err error
		if chatKind == "group" {
			_, err = c.api.PostGroupMessage(sendCtx, chatID, typingMsg)
		} else {
			_, err = c.api.PostC2CMessage(sendCtx, chatID, typingMsg)
		}
		if err != nil {
			logger.DebugCF("qq", "Failed to send typing indicator", map[string]any{
				"chat_id": chatID,
				"error":   err.Error(),
			})
		}
	}

	// Send immediately.
	sendTyping(c.ctx)

	typingCtx, cancel := context.WithCancel(c.ctx)
	go func() {
		ticker := time.NewTicker(typingResend)
		defer ticker.Stop()
		for {
			select {
			case <-typingCtx.Done():
				return
			case <-ticker.C:
				sendTyping(typingCtx)
			}
		}
	}()

	return cancel, nil
}

// SendMedia implements the channels.MediaSender interface.
// Supports both URL-based media and local file uploads via base64 encoding.
// For URLs: uses two-step upload (upload to get file_info, then send message).
// For local files: reads file, base64 encodes, uploads, then sends.
func (c *QQChannel) SendMedia(ctx context.Context, msg bus.OutboundMediaMessage) error {
	if !c.IsRunning() {
		return channels.ErrNotRunning
	}

	chatKind := c.getChatKind(msg.ChatID)

	// Get last message ID for passive reply context.
	var msgID string
	if v, ok := c.lastMsgID.Load(msg.ChatID); ok {
		if id, ok := v.(string); ok {
			msgID = id
		}
	}

	for _, part := range msg.Parts {
		// Map part type to QQ file type: 1=image, 2=video, 3=audio, 4=file.
		var fileType int
		switch part.Type {
		case "image":
			fileType = 1
		case "video":
			fileType = 2
		case "audio":
			fileType = 3
		default:
			fileType = 4 // file
		}

		// Determine media source: URL or local file.
		mediaURL := part.Ref
		var fileData []byte
		var fileName string

		if isHTTPURL(mediaURL) {
			// Use URL directly - will be uploaded by QQ API.
		} else {
			// Try resolving through media store first.
			store := c.GetMediaStore()
			if store != nil {
				resolved, err := store.Resolve(part.Ref)
				if err == nil && isHTTPURL(resolved) {
					mediaURL = resolved
				} else {
					// Not an HTTP URL, treat as local file path.
					mediaURL = resolved
				}
			}

			// If still not an HTTP URL, read as local file.
			if !isHTTPURL(mediaURL) {
				data, name, err := c.readLocalFile(mediaURL)
				if err != nil {
					logger.ErrorCF("qq", "Failed to read local file", map[string]any{
						"ref":   part.Ref,
						"error": err.Error(),
					})
					continue
				}
				fileData = data
				fileName = name
				mediaURL = "" // Clear URL since we're using file_data.
			}
		}

		// Step 1: Upload media to get file_info.
		var fileInfo string
		var uploadErr error

		if len(fileData) > 0 {
			// Upload local file via base64.
			fileInfo, uploadErr = c.uploadMediaWithFileData(ctx, msg.ChatID, chatKind, fileData, fileType, fileName, msgID)
		} else {
			// Upload via URL.
			fileInfo, uploadErr = c.uploadMediaWithURL(ctx, msg.ChatID, chatKind, mediaURL, fileType, msgID)
		}

		if uploadErr != nil {
			logger.ErrorCF("qq", "Failed to upload media", map[string]any{
				"type":    part.Type,
				"chat_id": msg.ChatID,
				"error":   uploadErr.Error(),
			})
			return fmt.Errorf("qq upload media: %w", channels.ErrTemporary)
		}

		// Step 2: Send media message with file_info.
		msgSeq := c.getMsgSeq(msg.ChatID)
		sendErr := c.sendMediaMessage(ctx, msg.ChatID, chatKind, fileInfo, msgID, msgSeq)
		if sendErr != nil {
			logger.ErrorCF("qq", "Failed to send media message", map[string]any{
				"type":    part.Type,
				"chat_id": msg.ChatID,
				"error":   sendErr.Error(),
			})
			return fmt.Errorf("qq send media: %w", channels.ErrTemporary)
		}

		logger.InfoCF("qq", "Media sent successfully", map[string]any{
			"type":    part.Type,
			"chat_id": msg.ChatID,
		})
	}

	return nil
}

// handleC2CMessage handles QQ private messages.
func (c *QQChannel) handleC2CMessage() event.C2CMessageEventHandler {
	return func(event *dto.WSPayload, data *dto.WSC2CMessageData) error {
		// deduplication check
		if c.isDuplicate(data.ID) {
			return nil
		}

		// extract user info
		var senderID string
		if data.Author != nil && data.Author.ID != "" {
			senderID = data.Author.ID
		} else {
			logger.WarnC("qq", "Received message with no sender ID")
			return nil
		}

		// extract message content
		content := data.Content
		if content == "" && len(data.Attachments) == 0 {
			logger.DebugC("qq", "Received empty message with no attachments, ignoring")
			return nil
		}

		logger.InfoCF("qq", "Received C2C message", map[string]any{
			"sender":      senderID,
			"length":      len(content),
			"attachments": len(data.Attachments),
		})

		// Store chat routing context.
		c.chatType.Store(senderID, "direct")
		c.lastMsgID.Store(senderID, data.ID)

		// Reset msg_seq counter for new inbound message.
		c.msgSeqCounters.Store(senderID, new(atomic.Uint64))

		// Process attachments and download them to media store.
		var mediaRefs []string
		if len(data.Attachments) > 0 {
			mediaRefs = c.processAttachments(data.Attachments, senderID)
		}

		metadata := map[string]string{}

		sender := bus.SenderInfo{
			Platform:    "qq",
			PlatformID:  data.Author.ID,
			CanonicalID: identity.BuildCanonicalID("qq", data.Author.ID),
		}

		if !c.IsAllowedSender(sender) {
			return nil
		}

		c.HandleMessage(c.ctx,
			bus.Peer{Kind: "direct", ID: senderID},
			data.ID,
			senderID,
			senderID,
			content,
			mediaRefs,
			metadata,
			sender,
		)

		return nil
	}
}

// handleGroupATMessage handles QQ group @ messages.
func (c *QQChannel) handleGroupATMessage() event.GroupATMessageEventHandler {
	return func(event *dto.WSPayload, data *dto.WSGroupATMessageData) error {
		// deduplication check
		if c.isDuplicate(data.ID) {
			return nil
		}

		// extract user info
		var senderID string
		if data.Author != nil && data.Author.ID != "" {
			senderID = data.Author.ID
		} else {
			logger.WarnC("qq", "Received group message with no sender ID")
			return nil
		}

		// extract message content (remove @ bot part)
		content := data.Content
		if content == "" && len(data.Attachments) == 0 {
			logger.DebugC("qq", "Received empty group message with no attachments, ignoring")
			return nil
		}

		// GroupAT event means bot is always mentioned; apply group trigger filtering
		respond, cleaned := c.ShouldRespondInGroup(true, content)
		if !respond {
			return nil
		}
		content = cleaned

		logger.InfoCF("qq", "Received group AT message", map[string]any{
			"sender":      senderID,
			"group":       data.GroupID,
			"length":      len(content),
			"attachments": len(data.Attachments),
		})

		// Store chat routing context using GroupID as chatID.
		c.chatType.Store(data.GroupID, "group")
		c.lastMsgID.Store(data.GroupID, data.ID)

		// Reset msg_seq counter for new inbound message.
		c.msgSeqCounters.Store(data.GroupID, new(atomic.Uint64))

		// Process attachments and download them to media store.
		var mediaRefs []string
		if len(data.Attachments) > 0 {
			mediaRefs = c.processAttachments(data.Attachments, data.GroupID)
		}

		metadata := map[string]string{
			"group_id": data.GroupID,
		}

		sender := bus.SenderInfo{
			Platform:    "qq",
			PlatformID:  data.Author.ID,
			CanonicalID: identity.BuildCanonicalID("qq", data.Author.ID),
		}

		if !c.IsAllowedSender(sender) {
			return nil
		}

		c.HandleMessage(c.ctx,
			bus.Peer{Kind: "group", ID: data.GroupID},
			data.ID,
			senderID,
			data.GroupID,
			content,
			mediaRefs,
			metadata,
			sender,
		)

		return nil
	}
}

// isDuplicate checks whether a message has been seen within the TTL window.
// It also enforces a hard cap on map size by evicting oldest entries.
func (c *QQChannel) isDuplicate(messageID string) bool {
	c.muDedup.Lock()
	defer c.muDedup.Unlock()

	if ts, exists := c.dedup[messageID]; exists && time.Since(ts) < dedupTTL {
		return true
	}

	// Enforce hard cap: evict oldest entries when at capacity.
	if len(c.dedup) >= dedupMaxSize {
		var oldestID string
		var oldestTS time.Time
		for id, ts := range c.dedup {
			if oldestID == "" || ts.Before(oldestTS) {
				oldestID = id
				oldestTS = ts
			}
		}
		if oldestID != "" {
			delete(c.dedup, oldestID)
		}
	}

	c.dedup[messageID] = time.Now()
	return false
}

// dedupJanitor periodically evicts expired entries from the dedup map.
func (c *QQChannel) dedupJanitor() {
	ticker := time.NewTicker(dedupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
			// Collect expired keys under read-like scan.
			c.muDedup.Lock()
			now := time.Now()
			var expired []string
			for id, ts := range c.dedup {
				if now.Sub(ts) >= dedupTTL {
					expired = append(expired, id)
				}
			}
			for _, id := range expired {
				delete(c.dedup, id)
			}
			c.muDedup.Unlock()
		}
	}
}

// isHTTPURL returns true if s starts with http:// or https://.
func isHTTPURL(s string) bool {
	return strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://")
}

// urlPattern matches URLs with explicit http(s):// scheme.
// Only scheme-prefixed URLs are matched to avoid false positives on bare text
// like version numbers (e.g., "1.2.3") or domain-like fragments.
var urlPattern = regexp.MustCompile(
	`(?i)` +
		`https?://` + // required scheme
		`(?:[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?\.)+` + // domain parts
		`[a-zA-Z]{2,}` + // TLD
		`(?:[/?#]\S*)?`, // optional path/query/fragment
)

// sanitizeURLs replaces dots in URL domains with "。" (fullwidth period)
// to prevent QQ's URL blacklist from rejecting the message.
func sanitizeURLs(text string) string {
	return urlPattern.ReplaceAllStringFunc(text, func(match string) string {
		// Split into scheme + rest (scheme is always present).
		idx := strings.Index(match, "://")
		scheme := match[:idx+3]
		rest := match[idx+3:]

		// Find where the domain ends (first / ? or #).
		domainEnd := len(rest)
		for i, ch := range rest {
			if ch == '/' || ch == '?' || ch == '#' {
				domainEnd = i
				break
			}
		}

		domain := rest[:domainEnd]
		path := rest[domainEnd:]

		// Replace dots in domain only.
		domain = strings.ReplaceAll(domain, ".", "。")

		return scheme + domain + path
	})
}

// readLocalFile reads a local file and returns its content, filename, and any error.
// Enforces a 5MB size limit for base64 encoding (which expands by ~33%).
func (c *QQChannel) readLocalFile(filePath string) ([]byte, string, error) {
	fileInfo, err := os.Stat(filePath)
	if err != nil {
		return nil, "", fmt.Errorf("file not found: %w", err)
	}

	const maxSize = 5 * 1024 * 1024 // 5MB limit for base64 encoding
	if fileInfo.Size() > maxSize {
		return nil, "", fmt.Errorf("file too large: %d bytes (max 5MB for base64)", fileInfo.Size())
	}

	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, "", fmt.Errorf("failed to read file: %w", err)
	}

	fileName := sanitizeFileName(fileInfo.Name())
	return data, fileName, nil
}

// uploadMediaWithURL uploads media via URL and returns file_info.
func (c *QQChannel) uploadMediaWithURL(ctx context.Context, chatID, chatKind, mediaURL string, fileType int, msgID string) (string, error) {
	richMedia := &dto.RichMediaMessage{
		EventID:    msgID,
		FileType:   uint64(fileType),
		URL:        mediaURL,
		SrvSendMsg: false, // Only upload, don't send yet
	}

	var msg *dto.Message
	var err error
	if chatKind == "group" {
		msg, err = c.api.PostGroupMessage(ctx, chatID, richMedia)
	} else {
		msg, err = c.api.PostC2CMessage(ctx, chatID, richMedia)
	}

	if err != nil {
		return "", fmt.Errorf("upload failed: %w", err)
	}

	return string(msg.FileInfo), nil
}

// uploadMediaWithFileData uploads media via base64-encoded file data and returns file_info.
func (c *QQChannel) uploadMediaWithFileData(ctx context.Context, chatID, chatKind string, fileData []byte, fileType int, fileName, msgID string) (string, error) {
	// Get access token
	token, err := c.tokenSource.Token()
	if err != nil {
		return "", fmt.Errorf("failed to get token: %w", err)
	}

	// Base64 encode file data
	base64Data := base64.StdEncoding.EncodeToString(fileData)

	// Build request body
	requestBody := map[string]interface{}{
		"file_type":    fileType,
		"file_data":    base64Data,
		"srv_send_msg": false,
	}

	// Add filename for file type (4)
	if fileType == 4 && fileName != "" {
		requestBody["file_name"] = fileName
	}

	bodyBytes, err := json.Marshal(requestBody)
	if err != nil {
		return "", fmt.Errorf("failed to marshal request: %w", err)
	}

	// Determine API endpoint
	var apiURL string
	if chatKind == "group" {
		apiURL = fmt.Sprintf("https://api.sgroup.qq.com/v2/groups/%s/files", chatID)
	} else {
		apiURL = fmt.Sprintf("https://api.sgroup.qq.com/v2/users/%s/files", chatID)
	}

	// Create HTTP request
	req, err := http.NewRequestWithContext(ctx, "POST", apiURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return "", fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Authorization", "QQBot "+token.AccessToken)
	req.Header.Set("Content-Type", "application/json")

	// Send request
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	// Read response
	respBody, _ := io.ReadAll(resp.Body)

	// Parse response
	var uploadResp struct {
		FileUUID string `json:"file_uuid"`
		FileInfo string `json:"file_info"`
		TTL      int    `json:"ttl"`
		Code     int    `json:"code"`
		Message  string `json:"message"`
	}

	if err := json.Unmarshal(respBody, &uploadResp); err != nil {
		return "", fmt.Errorf("failed to parse response: %w", err)
	}

	if resp.StatusCode != 200 || uploadResp.Code != 0 {
		return "", fmt.Errorf("upload failed: status=%d, code=%d, message=%s", resp.StatusCode, uploadResp.Code, uploadResp.Message)
	}

	return uploadResp.FileInfo, nil
}

// sendMediaMessage sends a rich media message using file_info.
func (c *QQChannel) sendMediaMessage(ctx context.Context, chatID, chatKind, fileInfo, msgID string, msgSeq int) error {
	// Get access token
	token, err := c.tokenSource.Token()
	if err != nil {
		return fmt.Errorf("failed to get token: %w", err)
	}

	// Build request body
	requestBody := map[string]interface{}{
		"msg_type": 7, // Rich media message type
		"media": map[string]string{
			"file_info": fileInfo,
		},
		"msg_seq": msgSeq,
	}

	if msgID != "" {
		requestBody["msg_id"] = msgID
	}

	bodyBytes, err := json.Marshal(requestBody)
	if err != nil {
		return fmt.Errorf("failed to marshal request: %w", err)
	}

	// Determine API endpoint
	var apiURL string
	if chatKind == "group" {
		apiURL = fmt.Sprintf("https://api.sgroup.qq.com/v2/groups/%s/messages", chatID)
	} else {
		apiURL = fmt.Sprintf("https://api.sgroup.qq.com/v2/users/%s/messages", chatID)
	}

	// Create HTTP request
	req, err := http.NewRequestWithContext(ctx, "POST", apiURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Authorization", "QQBot "+token.AccessToken)
	req.Header.Set("Content-Type", "application/json")

	// Send request
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("request failed: %w", err)
	}
	defer resp.Body.Close()

	// Parse response
	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return fmt.Errorf("failed to parse response: %w", err)
	}

	if resp.StatusCode != 200 {
		return fmt.Errorf("send failed: status=%d, response=%+v", resp.StatusCode, result)
	}

	return nil
}

// getMsgSeq generates a message sequence number for multi-part replies.
func (c *QQChannel) getMsgSeq(chatID string) int {
	timePart := time.Now().UnixMilli() % 100000000
	random := rand.Intn(65536)
	return int((timePart ^ int64(random)) % 65536)
}

// sanitizeFileName normalizes filename to UTF-8 NFC format required by QQ Bot API.
// Handles:
// 1. Unicode NFC normalization (converts macOS NFD to NFC)
// 2. Removes ASCII control characters (0x00-0x1F, 0x7F)
// 3. Trims whitespace
// 4. URI decodes percent-encoded filenames
func sanitizeFileName(name string) string {
	if name == "" {
		return name
	}

	result := strings.TrimSpace(name)

	// Try URI decoding for percent-encoded filenames
	if strings.Contains(result, "%") {
		if decoded, err := url.QueryUnescape(result); err == nil {
			result = decoded
		}
	}

	// Unicode NFC normalization
	result = norm.NFC.String(result)

	// Remove ASCII control characters
	controlChars := regexp.MustCompile(`[\x00-\x1F\x7F]`)
	result = controlChars.ReplaceAllString(result, "")

	return result
}

// processAttachments downloads attachments and saves them to the workspace directory.
// Returns a list of media references that can be used in InboundMessage.
func (c *QQChannel) processAttachments(attachments []*dto.MessageAttachment, chatID string) []string {
	if len(attachments) == 0 {
		return nil
	}

	store := c.GetMediaStore()
	if store == nil {
		logger.WarnC("qq", "Media store not available, cannot process attachments")
		return nil
	}

	// Build scope for media lifecycle tracking
	scope := channels.BuildMediaScope("qq", chatID, "")

	// Create workspace uploads directory
	uploadsDir := filepath.Join(c.workspacePath, "uploads")
	if err := os.MkdirAll(uploadsDir, 0755); err != nil {
		logger.ErrorCF("qq", "Failed to create uploads directory", map[string]any{
			"path":  uploadsDir,
			"error": err.Error(),
		})
		return nil
	}

	var mediaRefs []string
	for _, att := range attachments {
		if att.URL == "" {
			logger.DebugC("qq", "Attachment has no URL, skipping")
			continue
		}

		logger.InfoCF("qq", "Processing attachment", map[string]any{
			"filename":     att.FileName,
			"content_type": att.ContentType,
			"size":         att.Size,
			"url":          att.URL,
		})

		// Download the attachment
		data, err := c.downloadAttachment(att.URL)
		if err != nil {
			logger.ErrorCF("qq", "Failed to download attachment", map[string]any{
				"url":   att.URL,
				"error": err.Error(),
			})
			continue
		}

		// Save to workspace uploads directory
		savedPath, err := c.saveToWorkspace(data, att.FileName, uploadsDir)
		if err != nil {
			logger.ErrorCF("qq", "Failed to save attachment to workspace", map[string]any{
				"filename": att.FileName,
				"error":    err.Error(),
			})
			continue
		}

		// Prepare metadata
		meta := media.MediaMeta{
			Filename:    att.FileName,
			ContentType: att.ContentType,
			Source:      "qq",
		}

		// Register in media store so the agent loop can resolve the ref
		ref, err := store.Store(savedPath, meta, scope)
		if err != nil {
			logger.ErrorCF("qq", "Failed to register attachment in media store", map[string]any{
				"filename": att.FileName,
				"error":    err.Error(),
			})
			continue
		}

		mediaRefs = append(mediaRefs, ref)
		logger.InfoCF("qq", "Attachment saved to workspace", map[string]any{
			"filename": att.FileName,
			"path":     savedPath,
			"ref":      ref,
		})
	}

	return mediaRefs
}

// downloadAttachment downloads a file from the given URL.
func (c *QQChannel) downloadAttachment(url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(c.ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to download: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("download failed with status: %d", resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	return data, nil
}

// saveToWorkspace saves data to the workspace uploads directory, preserving the original filename.
// If a file with the same name already exists, a timestamp suffix is added to avoid overwriting.
func (c *QQChannel) saveToWorkspace(data []byte, filename string, uploadsDir string) (string, error) {
	// Sanitize filename: use NFC normalization and remove path separators
	filename = norm.NFC.String(filename)
	filename = filepath.Base(filename) // strip any directory components
	if filename == "" || filename == "." {
		filename = fmt.Sprintf("attachment_%d.dat", time.Now().UnixNano())
	}

	destPath := filepath.Join(uploadsDir, filename)

	// If file already exists, add timestamp suffix to avoid overwriting
	if _, err := os.Stat(destPath); err == nil {
		ext := filepath.Ext(filename)
		name := strings.TrimSuffix(filename, ext)
		destPath = filepath.Join(uploadsDir, fmt.Sprintf("%s_%d%s", name, time.Now().UnixNano(), ext))
	}

	// Write data to file
	if err := os.WriteFile(destPath, data, 0644); err != nil {
		return "", fmt.Errorf("failed to write file: %w", err)
	}

	return destPath, nil
}

// inferMediaType infers the media type from content type.
func (c *QQChannel) inferMediaType(contentType string) string {
	contentType = strings.ToLower(contentType)
	switch {
	case strings.HasPrefix(contentType, "image/"):
		return "image"
	case strings.HasPrefix(contentType, "video/"):
		return "video"
	case strings.HasPrefix(contentType, "audio/"), contentType == "voice":
		return "audio"
	default:
		return "file"
	}
}
