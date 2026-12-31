package imap

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/mail"
	"sort"
	"strconv"
	"strings"
	"time"
)

// MessageInfo contains headers only. Dates are selected by IMAP INTERNALDATE.
type MessageInfo struct {
	ID      string `json:"id"`
	From    string `json:"from"`
	Subject string `json:"subject"`
	Date    string `json:"date"`
}

// List returns at most limit messages after the given UID, within inclusive
// mailbox dates. Its cursor is a UID and should be reused with the same dates.
func (c *Connector) List(ctx context.Context, start, end time.Time, after string, limit int) ([]MessageInfo, string, error) {
	if end.Before(start) || limit < 1 || limit > 100 {
		return nil, "", errors.New("invalid search")
	}
	client, err := c.clientFactory(ctx, ClientConfig{Host: c.config.Host, Port: c.config.Port, UseSSL: c.config.UseSSL, Timeout: 10 * time.Second})
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = client.Logout() }()
	if err = client.Login(c.config.Username, c.config.Password); err != nil {
		return nil, "", err
	}
	if err = client.Select(c.config.Mailbox); err != nil {
		return nil, "", err
	}
	validity := client.UIDValidity()
	if !validUID(validity) {
		return nil, "", errors.New("imap_missing_uidvalidity")
	}
	criterion := fmt.Sprintf("SINCE %s BEFORE %s", start.Format("02-Jan-2006"), end.AddDate(0, 0, 1).Format("02-Jan-2006"))
	uids, err := client.Search(criterion)
	if err != nil {
		return nil, "", err
	}
	for _, uid := range uids {
		if !validUID(uid) {
			return nil, "", errors.New("imap_invalid_uid")
		}
	}
	sort.Slice(uids, func(i, j int) bool {
		a, _ := strconv.ParseUint(uids[i], 10, 32)
		b, _ := strconv.ParseUint(uids[j], 10, 32)
		return a < b
	})
	var afterN uint64
	if after != "" {
		parts := strings.Split(after, ":")
		if len(parts) != 4 || parts[0] != "email" || parts[1] != c.mailboxKey() || parts[2] != validity || !validUID(parts[3]) {
			return nil, "", errors.New("invalid cursor")
		}
		afterN, _ = strconv.ParseUint(parts[3], 10, 32)
	}
	result := make([]MessageInfo, 0, limit)
	next := ""
	for _, uid := range uids {
		n, _ := strconv.ParseUint(uid, 10, 32)
		if n <= afterN {
			continue
		}
		if len(result) == limit {
			next = result[len(result)-1].ID
			break
		}
		raw, err := client.FetchRFC822(uid)
		if err != nil {
			return nil, "", err
		}
		msg, err := mail.ReadMessage(bytes.NewReader(raw))
		if err != nil {
			return nil, "", err
		}
		result = append(result, MessageInfo{ID: "email:" + c.mailboxKey() + ":" + validity + ":" + uid, From: decodeHeader(msg.Header.Get("From")), Subject: decodeHeader(msg.Header.Get("Subject")), Date: strings.TrimSpace(msg.Header.Get("Date"))})
	}
	return result, next, nil
}
