package slack

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/config"
	"github.com/MosaviOrg/Mosavi-Switchboard-Service/internal/model/req"
)

var httpClient = &http.Client{Timeout: time.Second * 10}

// Report sends an alert message to Slack with structured data.
func Report[T any](handle string, message string, data T, cfg config.Env) error {
	if cfg.Slack.WebhookUrl == "" {
		return nil
	}

	dataJson, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal data to JSON: %v", err)
	}

	text := fmt.Sprintf("source: %v\nhandle: %v\nerror message: %v\ndata:\n%v\n", strings.TrimSpace(cfg.Slack.AlertSource), handle, message, string(dataJson))

	return send(cfg.Slack.WebhookUrl, req.PostToSlackRequest{Text: text})
}

// ReportMsg sends a simple text alert message to Slack.
func ReportMsg(handle string, message string, cfg config.Env) error {
	if cfg.Slack.WebhookUrl == "" {
		return nil
	}

	text := fmt.Sprintf("source: %v\nhandle: %v\nmessage: %v\n", strings.TrimSpace(cfg.Slack.AlertSource), handle, message)

	return send(cfg.Slack.WebhookUrl, req.PostToSlackRequest{Text: text})
}

func send(webhookUrl string, payload req.PostToSlackRequest) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal slack payload: %v", err)
	}

	// Errors are returned, not logged: the caller logs a failed alert once.
	resp, err := httpClient.Post(webhookUrl, "application/json", bytes.NewBuffer(body))
	if err != nil {
		// The *url.Error text contains the webhook URL, which is a secret: keep only the cause.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return fmt.Errorf("failed to send slack message: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("slack returned status: %d", resp.StatusCode)
	}

	return nil
}
