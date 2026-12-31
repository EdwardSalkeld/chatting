package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/bbmb"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/telegramhttp"
)

const telegramParseMode = "HTML"

// GetFileFunc fetches a file stored in the broker.
type GetFileFunc func(ctx context.Context, uri string) ([]byte, error)

type TelegramConfig struct {
	BotToken   string
	APIBaseURL string
	Timeout    time.Duration
	HTTPClient *http.Client
	// GetFile fetches an attachment by URI. Without it no attachment can be sent.
	GetFile GetFileFunc
}

type TelegramMessageSender struct {
	botToken   string
	apiBaseURL string
	client     *http.Client
	getFile    GetFileFunc
}

func NewTelegramMessageSender(config TelegramConfig) (*TelegramMessageSender, error) {
	if strings.TrimSpace(config.BotToken) == "" {
		return nil, errors.New("bot_token is required")
	}
	if strings.TrimSpace(config.APIBaseURL) == "" {
		return nil, errors.New("api_base_url is required")
	}
	timeout := config.Timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	if timeout < 0 {
		return nil, errors.New("timeout must be positive")
	}
	client := config.HTTPClient
	if client == nil {
		client = telegramhttp.NewClient(timeout)
	}
	return &TelegramMessageSender{
		botToken:   config.BotToken,
		apiBaseURL: strings.TrimRight(config.APIBaseURL, "/"),
		client:     client,
		getFile:    config.GetFile,
	}, nil
}

func (sender *TelegramMessageSender) Send(ctx context.Context, target string, message contracts.OutboundMessage) error {
	_, err := sender.SendWithResult(ctx, target, message)
	return err
}

// SendWithResult delivers a Telegram message and retains the Telegram-assigned
// message id. The ordinary Send method remains for dispatcher/test compatibility;
// callers that own a history ledger can opt into the richer result.
func (sender *TelegramMessageSender) SendWithResult(ctx context.Context, target string, message contracts.OutboundMessage) (TelegramSendResult, error) {
	if strings.TrimSpace(target) == "" {
		return TelegramSendResult{}, errors.New("target is required")
	}
	var topicID *int64
	if raw, present := message.Metadata["message_thread_id"]; present && raw != nil {
		value, ok := metadataPositiveInt(message.Metadata, "message_thread_id")
		if !ok {
			return TelegramSendResult{}, errors.New("telegram_topic_id_invalid")
		}
		topicID = &value
	}
	if message.Attachment == nil {
		if message.Body == nil || strings.TrimSpace(*message.Body) == "" {
			return TelegramSendResult{}, errors.New("body is required")
		}
		return sender.sendText(ctx, target, *message.Body, topicID)
	}

	file, err := sender.fetchAttachment(ctx, message.Attachment.URI)
	if err != nil {
		return TelegramSendResult{}, err
	}
	fileName := "attachment"
	if message.Attachment.Name != nil {
		fileName = *message.Attachment.Name
	}
	method := telegramAPIMethodForAttachment(fileName)
	fileField := "document"
	if method == "sendPhoto" {
		fileField = "photo"
	}
	payload := map[string]string{"chat_id": target}
	if topicID != nil {
		payload["message_thread_id"] = fmt.Sprint(*topicID)
	}
	captioned := false
	if message.Body != nil {
		caption := renderTelegramMarkdown(*message.Body)
		if captioned = telegramVisibleLength(caption) <= telegramCaptionLimit; captioned {
			payload["caption"] = caption
			payload["parse_mode"] = telegramParseMode
		}
	}
	response, err := sender.postMultipart(ctx, method, payload, fileField, fileName, file)
	if err == nil && response.OK {
		if message.Body != nil && !captioned {
			// Too long for a caption: follow the file with ordinary messages.
			result, err := sender.sendText(ctx, target, *message.Body, topicID)
			return result, partlySent(err)
		}
		return telegramSendResult(response)
	}
	if err == nil && captioned && isTelegramParseModeError(response) {
		fallback := map[string]string{"chat_id": target, "caption": *message.Body}
		if topicID != nil {
			fallback["message_thread_id"] = fmt.Sprint(*topicID)
		}
		response, err = sender.postMultipart(ctx, method, fallback, fileField, fileName, file)
		if err == nil && response.OK {
			return telegramSendResult(response)
		}
	}
	return TelegramSendResult{}, telegramFailure("telegram_attachment_send_failed", response, err)
}

func (sender *TelegramMessageSender) React(ctx context.Context, target string, messageID int64, emoji string) error {
	if strings.TrimSpace(target) == "" {
		return errors.New("target is required")
	}
	if messageID <= 0 {
		return errors.New("message_id must be positive")
	}
	if strings.TrimSpace(emoji) == "" {
		return errors.New("emoji is required")
	}
	payload := map[string]any{
		"chat_id":    target,
		"message_id": messageID,
		"reaction": []map[string]string{
			{"type": "emoji", "emoji": strings.TrimSpace(emoji)},
		},
	}
	response, err := sender.postJSON(ctx, "setMessageReaction", payload)
	if err != nil || !response.OK {
		return telegramFailure("telegram_reaction_failed", response, err)
	}
	return nil
}

func (sender *TelegramMessageSender) CreateForumTopic(ctx context.Context, chatID, name string) (int64, bool, error) {
	response, err := sender.postJSON(ctx, "createForumTopic", map[string]string{"chat_id": chatID, "name": name})
	if err != nil {
		return 0, false, fmt.Errorf("Telegram creation response unavailable")
	}
	if !response.OK {
		return 0, response.ErrorCode >= 400 && response.ErrorCode < 500, errors.New(describeTelegramResponseError("telegram_topic_create_failed", response))
	}
	var result struct {
		TopicID int64 `json:"message_thread_id"`
	}
	if json.Unmarshal(response.Result, &result) != nil || result.TopicID <= 0 {
		return 0, false, fmt.Errorf("Telegram creation response has no topic ID")
	}
	return result.TopicID, false, nil
}

// sendText sends body in as many messages as Telegram's length limit requires
// and returns the first one's result. A failure stops the remaining parts.
func (sender *TelegramMessageSender) sendText(ctx context.Context, target string, body string, topicID *int64) (TelegramSendResult, error) {
	var first TelegramSendResult
	for index, part := range splitTelegramText(strings.ReplaceAll(body, "\r\n", "\n")) {
		result, err := sender.sendTextPart(ctx, target, part, topicID)
		if err != nil {
			if index > 0 {
				err = partlySent(err)
			}
			return TelegramSendResult{}, err
		}
		if index == 0 {
			first = result
		}
	}
	return first, nil
}

func (sender *TelegramMessageSender) sendTextPart(ctx context.Context, target string, body string, topicID *int64) (TelegramSendResult, error) {
	payload := map[string]any{
		"chat_id":    target,
		"text":       renderTelegramMarkdown(body),
		"parse_mode": telegramParseMode,
	}
	if topicID != nil {
		payload["message_thread_id"] = *topicID
	}
	response, err := sender.postJSON(ctx, "sendMessage", payload)
	if err == nil && response.OK {
		return telegramSendResult(response)
	}
	if err == nil && isTelegramParseModeError(response) {
		fallback := map[string]any{"chat_id": target, "text": body}
		if topicID != nil {
			fallback["message_thread_id"] = *topicID
		}
		response, err = sender.postJSON(ctx, "sendMessage", fallback)
		if err == nil && response.OK {
			return telegramSendResult(response)
		}
	}
	return TelegramSendResult{}, telegramFailure("telegram_send_failed", response, err)
}

type TelegramSendResult struct {
	MessageID int64
	TopicID   *int64
}

type telegramAPIResponse struct {
	OK          bool            `json:"ok"`
	ErrorCode   int             `json:"error_code"`
	Description string          `json:"description"`
	Result      json.RawMessage `json:"result,omitempty"`
}

type telegramAPIMessage struct {
	MessageID int64  `json:"message_id"`
	TopicID   *int64 `json:"message_thread_id"`
}

func telegramSendResult(response telegramAPIResponse) (TelegramSendResult, error) {
	var result telegramAPIMessage
	if len(response.Result) == 0 || json.Unmarshal(response.Result, &result) != nil || result.MessageID <= 0 {
		return TelegramSendResult{}, errors.New("telegram_response_missing_message_id")
	}
	return TelegramSendResult{MessageID: result.MessageID, TopicID: result.TopicID}, nil
}

func (sender *TelegramMessageSender) postJSON(ctx context.Context, method string, payload any) (telegramAPIResponse, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return telegramAPIResponse{}, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, sender.methodURL(method), bytes.NewReader(body))
	if err != nil {
		return telegramAPIResponse{}, err
	}
	request.Header.Set("Content-Type", "application/json")
	return sender.do(request)
}

func (sender *TelegramMessageSender) postMultipart(ctx context.Context, method string, payload map[string]string, fileField string, fileName string, file []byte) (telegramAPIResponse, error) {
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for key, value := range payload {
		if err := writer.WriteField(key, value); err != nil {
			return telegramAPIResponse{}, err
		}
	}
	mimeType := mime.TypeByExtension(filepath.Ext(fileName))
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	part, err := writer.CreatePart(map[string][]string{
		"Content-Disposition": {multipart.FileContentDisposition(fileField, fileName)},
		"Content-Type":        {mimeType},
	})
	if err != nil {
		return telegramAPIResponse{}, err
	}
	if _, err := part.Write(file); err != nil {
		return telegramAPIResponse{}, err
	}
	if err := writer.Close(); err != nil {
		return telegramAPIResponse{}, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, sender.methodURL(method), &body)
	if err != nil {
		return telegramAPIResponse{}, err
	}
	request.Header.Set("Content-Type", writer.FormDataContentType())
	return sender.do(request)
}

func (sender *TelegramMessageSender) do(request *http.Request) (telegramAPIResponse, error) {
	response, err := doTrackingConnection(sender.client, request)
	if err != nil {
		return telegramAPIResponse{}, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		return telegramAPIResponse{}, err
	}
	var parsed telegramAPIResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return telegramAPIResponse{}, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return parsed, nil
	}
	return parsed, nil
}

func (sender *TelegramMessageSender) methodURL(method string) string {
	return sender.apiBaseURL + "/bot" + sender.botToken + "/" + method
}

// fetchAttachment only accepts files stored in the broker. The URI comes from
// the agent, so opening a local path would let it read the handler's files.
func (sender *TelegramMessageSender) fetchAttachment(ctx context.Context, uri string) ([]byte, error) {
	if sender.getFile == nil || !strings.HasPrefix(uri, bbmb.FileScheme) {
		return nil, errors.New("telegram_attachment_unsupported_uri")
	}
	file, err := sender.getFile(ctx, uri)
	if errors.Is(err, bbmb.ErrFileUnavailable) {
		return nil, errors.New("telegram_attachment_missing")
	}
	if err != nil {
		return nil, notSentError{errors.New("telegram_attachment_fetch_failed")}
	}
	return file, nil
}

func telegramAPIMethodForAttachment(filePath string) string {
	mimeType := mime.TypeByExtension(filepath.Ext(filePath))
	if strings.HasPrefix(mimeType, "image/") {
		return "sendPhoto"
	}
	return "sendDocument"
}

// telegramFailure reports a failed call, marked as not sent when Telegram was
// never reached or explicitly refused for now (rate limit or server error).
func telegramFailure(prefix string, response telegramAPIResponse, cause error) error {
	err := errors.New(describeTelegramResponseError(prefix, response))
	if isNotSent(cause) || response.ErrorCode == http.StatusTooManyRequests || response.ErrorCode >= 500 {
		return notSentError{err}
	}
	return err
}

// partlySent removes the not-sent mark once something has reached the chat,
// because an automatic retry would repeat it.
func partlySent(err error) error {
	if err == nil {
		return nil
	}
	return errors.New(err.Error())
}

func isTelegramParseModeError(response telegramAPIResponse) bool {
	return strings.Contains(strings.ToLower(response.Description), "parse entities")
}

// describeTelegramResponseError appends the Telegram API description (for example
// "Bad Request: REACTION_INVALID") to the reason code so dispatch failures are
// diagnosable from the logged/emailed reason rather than an opaque code.
func describeTelegramResponseError(prefix string, response telegramAPIResponse) string {
	if description := strings.TrimSpace(response.Description); description != "" {
		return prefix + " description=" + description
	}
	return prefix
}
