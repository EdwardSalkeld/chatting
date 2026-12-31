package imap

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/idleconn"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/mailtext"
)

const Source = "email"

type responseError struct{ status string }

func (err *responseError) Error() string { return "imap_response_" + err.status }

func safeResponseError(line string) error {
	fields := strings.Fields(line)
	status := "unknown"
	if len(fields) > 1 {
		switch fields[1] {
		case "NO", "BAD", "BYE":
			status = strings.ToLower(fields[1])
		}
	}
	return &responseError{status: status}
}

type Client interface {
	Login(username string, password string) error
	Select(mailbox string) error
	UIDValidity() string
	Search(criterion string) ([]string, error)
	FetchRFC822(uid string) ([]byte, error)
	MarkSeen(uid string) error
	Logout() error
}

type ClientFactory func(ctx context.Context, config ClientConfig) (Client, error)

type ClientConfig struct {
	Host   string
	Port   int
	UseSSL bool
	// Timeout bounds connecting and the TLS handshake.
	Timeout time.Duration
	// IOTimeout bounds each read and write after that; zero means
	// DefaultIOTimeout.
	IOTimeout time.Duration
}

type Config struct {
	Host            string
	Port            int
	Username        string
	Password        string
	Mailbox         string
	SearchCriterion string
	AttachmentDir   string
	ContextRefs     []string
	UseSSL          bool
	Now             func() time.Time
	ClientFactory   ClientFactory
}

type Connector struct {
	config        Config
	clientFactory ClientFactory
	now           func() time.Time
	attachmentDir string
	pollDelay     time.Duration
	nextPollAt    time.Time
}

func New(config Config) (*Connector, error) {
	if strings.TrimSpace(config.Host) == "" {
		return nil, errors.New("host is required")
	}
	if strings.TrimSpace(config.Username) == "" {
		return nil, errors.New("username is required")
	}
	if config.Password == "" {
		return nil, errors.New("password is required")
	}
	if config.Port <= 0 {
		return nil, errors.New("port must be positive")
	}
	if strings.TrimSpace(config.Mailbox) == "" {
		config.Mailbox = "INBOX"
	}
	if strings.TrimSpace(config.SearchCriterion) == "" {
		config.SearchCriterion = "UNSEEN"
	}
	now := config.Now
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	factory := config.ClientFactory
	if factory == nil {
		factory = DialClient
	}
	config.Host = strings.TrimSpace(config.Host)
	config.Username = strings.TrimSpace(config.Username)
	config.Mailbox = strings.TrimSpace(config.Mailbox)
	config.SearchCriterion = strings.TrimSpace(config.SearchCriterion)
	attachmentDir := config.AttachmentDir
	if attachmentDir == "" {
		attachmentDir = filepath.Join(os.TempDir(), "chatting-email-attachments")
	}
	if !filepath.IsAbs(attachmentDir) {
		return nil, errors.New("attachment directory must be absolute")
	}
	return &Connector{
		config:        config,
		clientFactory: factory,
		now:           now,
		attachmentDir: attachmentDir,
	}, nil
}

func (connector *Connector) Poll(ctx context.Context) (envelopes []contracts.TaskEnvelope, pollErr error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if connector.now().Before(connector.nextPollAt) {
		return nil, nil
	}
	stage := "connect"
	defer func() {
		if ctx.Err() != nil {
			pollErr = ctx.Err()
			return
		}
		if pollErr != nil {
			if connector.pollDelay == 0 {
				connector.pollDelay = time.Second
			} else {
				connector.pollDelay = min(connector.pollDelay*2, time.Minute)
			}
			connector.nextPollAt = connector.now().Add(connector.pollDelay)
			// Do not log server text, credentials, mailbox names or message data.
			kind := "server_or_protocol"
			var response *responseError
			if errors.As(pollErr, &response) {
				kind = "server_" + response.status
			}
			var netError net.Error
			if errors.As(pollErr, &netError) {
				kind = "network"
				if netError.Timeout() {
					kind = "timeout"
				}
			}
			log.Printf("IMAP polling failed: stage=%s kind=%s retry_in=%s", stage, kind, connector.pollDelay)
			pollErr = nil
			return
		}
		if connector.pollDelay != 0 {
			log.Print("IMAP polling recovered")
		}
		connector.pollDelay = 0
		connector.nextPollAt = time.Time{}
	}()
	client, err := connector.clientFactory(ctx, ClientConfig{
		Host: connector.config.Host, Port: connector.config.Port,
		UseSSL: connector.config.UseSSL, Timeout: 10 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = client.Logout() }()
	stage = "login"
	if err := client.Login(connector.config.Username, connector.config.Password); err != nil {
		return nil, err
	}
	stage = "select"
	if err := client.Select(connector.config.Mailbox); err != nil {
		return nil, err
	}
	validity := client.UIDValidity()
	if !validUID(validity) {
		return nil, errors.New("imap_missing_uidvalidity")
	}
	stage = "search"
	uids, err := client.Search(connector.config.SearchCriterion)
	if err != nil {
		return nil, err
	}
	envelopes = make([]contracts.TaskEnvelope, 0, len(uids))
	var decodeErr error
	for _, uid := range uids {
		if !validUID(uid) {
			return envelopes, errors.New("imap_invalid_uid")
		}
		stage = "fetch"
		raw, err := client.FetchRFC822(uid)
		// Return already-fetched envelopes even if a later fetch fails.
		if err != nil {
			return envelopes, err
		}
		if len(raw) == 0 {
			return envelopes, errors.New("imap_empty_message")
		}
		envelope, err := connector.toEnvelope(validity, uid, raw)
		if err != nil {
			decodeErr = err
			continue
		}
		envelopes = append(envelopes, envelope)
	}
	return envelopes, decodeErr
}

func validUID(value string) bool {
	n, err := strconv.ParseUint(value, 10, 32)
	return err == nil && n > 0 && strconv.FormatUint(n, 10) == value
}

func (connector *Connector) mailboxKey() string {
	identity := fmt.Sprintf("%q:%q:%q:%d", connector.config.Host, connector.config.Username, connector.config.Mailbox, connector.config.Port)
	digest := sha256.Sum256([]byte(identity))
	return fmt.Sprintf("%x", digest[:16])
}

// Retrieve fetches a previously ingested message without changing its read state.
func (connector *Connector) Retrieve(ctx context.Context, envelopeID string) (contracts.TaskEnvelope, error) {
	parts := strings.Split(envelopeID, ":")
	if len(parts) != 4 || parts[0] != "email" || parts[1] != connector.mailboxKey() || !validUID(parts[2]) || !validUID(parts[3]) {
		return contracts.TaskEnvelope{}, errors.New("imap_invalid_envelope_id")
	}
	client, err := connector.clientFactory(ctx, ClientConfig{Host: connector.config.Host, Port: connector.config.Port, UseSSL: connector.config.UseSSL, Timeout: 10 * time.Second})
	if err != nil {
		return contracts.TaskEnvelope{}, err
	}
	defer func() { _ = client.Logout() }()
	if err := client.Login(connector.config.Username, connector.config.Password); err != nil {
		return contracts.TaskEnvelope{}, err
	}
	if err := client.Select(connector.config.Mailbox); err != nil {
		return contracts.TaskEnvelope{}, err
	}
	if client.UIDValidity() != parts[2] {
		return contracts.TaskEnvelope{}, errors.New("imap_uidvalidity_changed")
	}
	raw, err := client.FetchRFC822(parts[3])
	if err != nil {
		return contracts.TaskEnvelope{}, err
	}
	if len(raw) == 0 {
		return contracts.TaskEnvelope{}, errors.New("imap_empty_message")
	}
	return connector.toEnvelope(parts[2], parts[3], raw)
}

// AckEnvelope is called only after durable publication (or a dedupe hit).
// A fresh session checks UIDVALIDITY so a recreated mailbox cannot cause an
// old acknowledgement to mark an unrelated message as seen.
func (connector *Connector) AckEnvelope(ctx context.Context, envelopeID string) error {
	parts := strings.Split(envelopeID, ":")
	if len(parts) != 4 || parts[0] != "email" || parts[1] != connector.mailboxKey() || !validUID(parts[2]) || !validUID(parts[3]) {
		return errors.New("imap_invalid_envelope_id")
	}
	client, err := connector.clientFactory(ctx, ClientConfig{
		Host: connector.config.Host, Port: connector.config.Port,
		UseSSL: connector.config.UseSSL, Timeout: 10 * time.Second,
	})
	if err != nil {
		return err
	}
	defer func() { _ = client.Logout() }()
	if err := client.Login(connector.config.Username, connector.config.Password); err != nil {
		return err
	}
	if err := client.Select(connector.config.Mailbox); err != nil {
		return err
	}
	if client.UIDValidity() != parts[2] {
		return errors.New("imap_uidvalidity_changed")
	}
	return client.MarkSeen(parts[3])
}

func (connector *Connector) toEnvelope(validity, uid string, raw []byte) (contracts.TaskEnvelope, error) {
	parsed, err := mail.ReadMessage(bytes.NewReader(raw))
	if err != nil {
		return contracts.TaskEnvelope{}, err
	}
	fromHeader := parsed.Header.Get("From")
	fromAddress := ""
	if address, err := mail.ParseAddress(fromHeader); err == nil {
		fromAddress = address.Address
	}
	target := fromAddress
	if target == "" {
		target = connector.config.Username
	}
	subject := strings.TrimSpace(decodeHeader(parsed.Header.Get("Subject")))
	if subject == "" {
		subject = "(no subject)"
	}
	body, attachments, err := extractMessageContent(parsed, connector.mailboxKey()+"-"+validity+"-"+uid, connector.attachmentDir)
	if err != nil {
		return contracts.TaskEnvelope{}, err
	}
	receivedAt := parseReceivedAt(parsed.Header.Get("Date"), connector.now())
	eventID := "email:" + connector.mailboxKey() + ":" + validity + ":" + uid
	var actor *string
	if fromAddress != "" {
		value := fromAddress
		actor = &value
	}
	metadata := map[string]any{}
	for _, header := range []struct{ name, key string }{
		{"Message-ID", "message_id"},
		{"In-Reply-To", "in_reply_to"},
		{"References", "references"},
	} {
		if value := strings.TrimSpace(parsed.Header.Get(header.name)); value != "" {
			metadata[header.key] = value
		}
	}
	return contracts.TaskEnvelope{
		SchemaVersion: contracts.SchemaVersion,
		ID:            eventID,
		Source:        Source,
		ReceivedAt:    contracts.NewTimestamp(receivedAt),
		Actor:         actor,
		Content:       "Subject: " + subject + "\n\n" + body,
		Attachments:   attachments,
		ContextRefs:   append([]string{}, connector.config.ContextRefs...),
		ReplyChannel:  contracts.ReplyChannel{Type: "email", Target: target, Metadata: metadata},
		DedupeKey:     eventID,
	}, nil
}

func decodeHeader(value string) string {
	decoded, err := new(mime.WordDecoder).DecodeHeader(value)
	if err != nil {
		return value
	}
	return decoded
}

type headerGetter interface {
	Get(key string) string
}

type extractedContent struct {
	plainTexts  []string
	htmlTexts   []string
	attachments []contracts.AttachmentRef
	err         error
}

func extractMessageContent(message *mail.Message, uid string, attachmentDir string) (string, []contracts.AttachmentRef, error) {
	content := extractedContent{}
	attachmentIndex := 0
	extractEntityContent(message.Header, message.Body, uid, attachmentDir, &attachmentIndex, &content)
	if content.err != nil {
		return "", nil, content.err
	}
	for _, candidate := range append(content.plainTexts, content.htmlTexts...) {
		if strings.TrimSpace(candidate) != "" {
			return strings.TrimSpace(candidate), content.attachments, nil
		}
	}
	return "(empty body)", content.attachments, nil
}

func extractEntityContent(
	header headerGetter,
	reader io.Reader,
	uid string,
	attachmentDir string,
	attachmentIndex *int,
	content *extractedContent,
) {
	if content.err != nil {
		return
	}
	mediaType, params, err := mime.ParseMediaType(header.Get("Content-Type"))
	if err != nil {
		mediaType = "text/plain"
		params = map[string]string{}
	}
	mediaType = strings.ToLower(mediaType)

	if strings.HasPrefix(mediaType, "multipart/") {
		boundary := params["boundary"]
		if strings.TrimSpace(boundary) == "" {
			content.err = errors.New("imap_missing_mime_boundary")
			return
		}
		multiReader := multipart.NewReader(reader, boundary)
		for {
			part, err := multiReader.NextPart()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				content.err = err
				return
			}
			extractEntityContent(part.Header, part, uid, attachmentDir, attachmentIndex, content)
		}
	}

	if mediaType == "message/rfc822" {
		raw, err := decodeBody(header, reader)
		if err != nil {
			content.err = err
			return
		}
		if len(raw) == 0 {
			content.err = errors.New("imap_empty_nested_message")
			return
		}
		nested, err := mail.ReadMessage(bytes.NewReader(raw))
		if err != nil {
			content.err = err
			return
		}
		extractEntityContent(nested.Header, nested.Body, uid, attachmentDir, attachmentIndex, content)
		return
	}

	disposition, dispositionParams, _ := mime.ParseMediaType(header.Get("Content-Disposition"))
	disposition = strings.ToLower(disposition)
	filename := strings.TrimSpace(dispositionParams["filename"])
	if filename == "" {
		filename = strings.TrimSpace(params["name"])
	}
	if filename != "" {
		filename = decodeHeader(filename)
	}
	if disposition == "attachment" || filename != "" {
		payload, err := decodeBody(header, reader)
		if err != nil {
			content.err = err
			return
		}
		*attachmentIndex = *attachmentIndex + 1
		ref, err := writeAttachment(payload, uid, attachmentDir, filename, mediaType, *attachmentIndex)
		if err != nil {
			content.err = err
			return
		}
		content.attachments = append(content.attachments, ref)
		return
	}

	switch mediaType {
	case "text/plain":
		raw, err := decodeBody(header, reader)
		if err != nil {
			content.err = err
			return
		}
		if body := strings.TrimSpace(string(raw)); body != "" {
			content.plainTexts = append(content.plainTexts, body)
		}
	case "text/html":
		raw, err := decodeBody(header, reader)
		if err != nil {
			content.err = err
			return
		}
		if body := mailtext.HTMLToText(string(raw)); body != "" {
			content.htmlTexts = append(content.htmlTexts, body)
		}
	}
}

func decodeBody(header headerGetter, reader io.Reader) ([]byte, error) {
	var decoded io.Reader = reader
	switch strings.ToLower(strings.TrimSpace(header.Get("Content-Transfer-Encoding"))) {
	case "base64":
		decoded = base64.NewDecoder(base64.StdEncoding, reader)
	case "quoted-printable":
		decoded = quotedprintable.NewReader(reader)
	}
	raw, err := io.ReadAll(decoded)
	return raw, err
}

func writeAttachment(
	payload []byte,
	uid string,
	attachmentDir string,
	filename string,
	mediaType string,
	index int,
) (contracts.AttachmentRef, error) {
	safeName := safeAttachmentName(filename, mediaType, index)
	safeUID := filepath.Base(uid)
	if uid != safeUID || uid == "." || uid == ".." || index < 1 {
		return contracts.AttachmentRef{}, errors.New("imap_invalid_attachment_path")
	}
	if err := os.MkdirAll(attachmentDir, 0o750); err != nil {
		return contracts.AttachmentRef{}, err
	}
	root, err := os.OpenRoot(attachmentDir)
	if err != nil {
		return contracts.AttachmentRef{}, err
	}
	defer root.Close()
	relDir := filepath.Join(safeUID, strconv.Itoa(index))
	if err := root.MkdirAll(relDir, 0o750); err != nil {
		return contracts.AttachmentRef{}, err
	}
	// The handler may have a restrictive umask and run as a different user.
	for _, dir := range []string{safeUID, relDir} {
		info, err := root.Stat(dir)
		if err != nil {
			return contracts.AttachmentRef{}, err
		}
		if err := root.Chmod(dir, 0o750|(info.Mode()&os.ModeSetgid)); err != nil {
			return contracts.AttachmentRef{}, err
		}
	}
	relPath := filepath.Join(relDir, safeName)
	if err := root.WriteFile(relPath, payload, 0o640); err != nil {
		return contracts.AttachmentRef{}, err
	}
	if err := root.Chmod(relPath, 0o640); err != nil {
		return contracts.AttachmentRef{}, err
	}
	name := safeName
	return contracts.AttachmentRef{
		URI:  (&url.URL{Scheme: "file", Path: filepath.Join(attachmentDir, relPath)}).String(),
		Name: &name,
	}, nil
}

func safeAttachmentName(filename string, mediaType string, index int) string {
	candidate := strings.TrimSpace(filename)
	if candidate == "" {
		return fmt.Sprintf("attachment-%d%s", index, extensionForMediaType(mediaType))
	}
	candidate = filepath.Base(candidate)
	candidate = strings.Map(func(r rune) rune {
		switch r {
		case '/', '\\', 0:
			return -1
		default:
			return r
		}
	}, candidate)
	if strings.TrimSpace(candidate) == "" {
		return fmt.Sprintf("attachment-%d%s", index, extensionForMediaType(mediaType))
	}
	return candidate
}

func extensionForMediaType(mediaType string) string {
	switch strings.ToLower(strings.TrimSpace(mediaType)) {
	case "application/pdf":
		return ".pdf"
	case "image/jpeg":
		return ".jpg"
	case "image/png":
		return ".png"
	case "text/plain":
		return ".txt"
	case "message/rfc822":
		return ".eml"
	default:
		return ""
	}
}

func parseReceivedAt(value string, fallback time.Time) time.Time {
	if strings.TrimSpace(value) == "" {
		return fallback.UTC()
	}
	parsed, err := mail.ParseDate(value)
	if err != nil {
		return fallback.UTC()
	}
	return parsed.UTC()
}

// DefaultIOTimeout is how long the server may stay silent mid-command before
// the poll gives up. It is per read or write, so a large FETCH that keeps
// streaming is never cut short.
const DefaultIOTimeout = 60 * time.Second

type NetClient struct {
	conn        net.Conn
	reader      *bufio.Reader
	writer      *bufio.Writer
	nextID      atomic.Uint64
	stopCancel  func() bool
	broken      bool
	uidValidity string
}

func DialClient(ctx context.Context, config ClientConfig) (Client, error) {
	if config.Timeout <= 0 {
		config.Timeout = 10 * time.Second
	}
	if config.IOTimeout <= 0 {
		config.IOTimeout = DefaultIOTimeout
	}
	address := net.JoinHostPort(config.Host, strconv.Itoa(config.Port))
	dialer := net.Dialer{Timeout: config.Timeout}
	rawConn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	conn := idleconn.Wrap(rawConn, config.IOTimeout)
	if config.UseSSL {
		tlsConn := tls.Client(conn, &tls.Config{
			ServerName: config.Host,
			MinVersion: tls.VersionTLS12,
		})
		handshakeCtx, cancel := context.WithTimeout(ctx, config.Timeout)
		err := tlsConn.HandshakeContext(handshakeCtx)
		cancel()
		if err != nil {
			_ = rawConn.Close()
			return nil, err
		}
		conn = tlsConn
	}
	client := &NetClient{
		conn:   conn,
		reader: bufio.NewReader(conn),
		writer: bufio.NewWriter(conn),
		// Closing on cancellation unblocks a stalled command at shutdown
		// instead of waiting out the I/O timeout.
		stopCancel: context.AfterFunc(ctx, func() { _ = rawConn.Close() }),
	}
	if _, err := client.reader.ReadString('\n'); err != nil {
		client.stopCancel()
		_ = conn.Close()
		return nil, err
	}
	return client, nil
}

func (client *NetClient) Login(username string, password string) error {
	_, err := client.commandOK("LOGIN %s %s", quoteIMAP(username), quoteIMAP(password))
	return err
}

func (client *NetClient) Select(mailbox string) error {
	client.uidValidity = ""
	lines, err := client.commandOK("SELECT %s", quoteIMAP(mailbox))
	if err != nil {
		return err
	}
	for _, line := range lines {
		if matches := uidValidityPattern.FindStringSubmatch(line); len(matches) == 2 {
			client.uidValidity = matches[1]
		}
	}
	if !validUID(client.uidValidity) {
		return errors.New("imap_missing_uidvalidity")
	}
	return nil
}

var uidValidityPattern = regexp.MustCompile(`(?i)\[UIDVALIDITY ([0-9]+)\]`)

func (client *NetClient) UIDValidity() string { return client.uidValidity }

func (client *NetClient) Search(criterion string) ([]string, error) {
	lines, err := client.commandOK("UID SEARCH %s", criterion)
	if err != nil {
		return nil, err
	}
	for _, line := range lines {
		if strings.HasPrefix(line, "* SEARCH") {
			fields := strings.Fields(strings.TrimPrefix(line, "* SEARCH"))
			return fields, nil
		}
	}
	return []string{}, nil
}

func (client *NetClient) FetchRFC822(uid string) ([]byte, error) {
	tag := client.nextTag()
	if !validUID(uid) {
		return nil, errors.New("imap_invalid_uid")
	}
	if err := client.writeCommand(tag, "UID FETCH %s (BODY.PEEK[])", uid); err != nil {
		return nil, client.ioFailed(err)
	}
	var payload []byte
	for {
		line, err := client.reader.ReadString('\n')
		if err != nil {
			return nil, client.ioFailed(err)
		}
		line = strings.TrimRight(line, "\r\n")
		if strings.HasPrefix(line, tag+" ") {
			if strings.Contains(line, " OK") {
				return payload, nil
			}
			return nil, safeResponseError(line)
		}
		size, ok := literalSize(line)
		if !ok {
			continue
		}
		payload = make([]byte, size)
		if _, err := io.ReadFull(client.reader, payload); err != nil {
			return nil, client.ioFailed(err)
		}
	}
}

func (client *NetClient) MarkSeen(uid string) error {
	if !validUID(uid) {
		return errors.New("imap_invalid_uid")
	}
	_, err := client.commandOK("UID STORE %s +FLAGS.SILENT (\\Seen)", uid)
	return err
}

func (client *NetClient) Logout() error {
	defer client.stopCancel()
	if client.broken {
		return client.conn.Close()
	}
	_, err := client.commandOK("LOGOUT")
	if closeErr := client.conn.Close(); err == nil {
		err = closeErr
	}
	return err
}

func (client *NetClient) commandOK(format string, args ...any) ([]string, error) {
	tag := client.nextTag()
	if err := client.writeCommand(tag, format, args...); err != nil {
		return nil, client.ioFailed(err)
	}
	lines := []string{}
	for {
		line, err := client.reader.ReadString('\n')
		if err != nil {
			return lines, client.ioFailed(err)
		}
		line = strings.TrimRight(line, "\r\n")
		if strings.HasPrefix(line, tag+" ") {
			if strings.Contains(line, " OK") {
				return append(lines, line), nil
			}
			return lines, safeResponseError(line)
		}
		lines = append(lines, line)
	}
}

// ioFailed marks the session unusable: after a timeout or short read the
// stream position is unknown, so Logout must close rather than send LOGOUT
// and wait out another timeout.
func (client *NetClient) ioFailed(err error) error {
	client.broken = true
	return err
}

func (client *NetClient) writeCommand(tag string, format string, args ...any) error {
	if _, err := fmt.Fprintf(client.writer, tag+" "+format+"\r\n", args...); err != nil {
		return err
	}
	return client.writer.Flush()
}

func (client *NetClient) nextTag() string {
	return fmt.Sprintf("A%04d", client.nextID.Add(1))
}

func quoteIMAP(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `\"`) + `"`
}

var literalPattern = regexp.MustCompile(`\{(\d+)\}$`)

func literalSize(line string) (int, bool) {
	matches := literalPattern.FindStringSubmatch(line)
	if len(matches) != 2 {
		return 0, false
	}
	size, err := strconv.Atoi(matches[1])
	if err != nil {
		return 0, false
	}
	return size, true
}
