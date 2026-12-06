package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"eventix/pkg/emailverification"
	"html/template"
	"io"
	"net/http"
	"strconv"
	"time"
)

//go:embed templates/verify_email.html
var verifyEmailHTML string

var verifyEmailTemplate = template.Must(
	template.New("verify_email_v1").Parse(verifyEmailHTML),
)

type sendResult struct {
	providerID string
	httpStatus int
	retry      bool
	retryAfter time.Duration
}

func (w *worker) send(ctx context.Context, job emailJob, delivery emailverification.Delivery) sendResult {
	var htmlBody bytes.Buffer
	if err := verifyEmailTemplate.Execute(&htmlBody, struct {
		Code string
	}{Code: delivery.Code}); err != nil {
		w.logger.ErrorContext(ctx, "Render verification email failed", "message_id", job.id, "error", err)
		return sendResult{}
	}

	body, err := json.Marshal(struct {
		From    string   `json:"from"`
		To      []string `json:"to"`
		Subject string   `json:"subject"`
		HTML    string   `json:"html"`
		Text    string   `json:"text"`
	}{
		From:    job.sender,
		To:      []string{delivery.Recipient},
		Subject: "Подтверждение регистрации в Eventix",
		HTML:    htmlBody.String(),
		Text: "Код подтверждения: " + delivery.Code +
			"\nКод действует 10 минут с момента запроса." +
			"\nЕсли ты не регистрировался в Eventix, проигнорируй это письмо.",
	})
	if err != nil {
		return sendResult{}
	}

	req, err := http.NewRequestWithContext(
		ctx, http.MethodPost, "https://api.resend.com/emails", bytes.NewReader(body),
	)
	if err != nil {
		return sendResult{}
	}
	req.Header.Set("Authorization", "Bearer "+w.apiKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "verify-email/"+job.id.String())

	resp, err := w.client.Do(req)
	if err != nil {
		return sendResult{retry: true}
	}
	defer func() { _ = resp.Body.Close() }()

	result := sendResult{
		httpStatus: resp.StatusCode,
		retryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
	}
	decoder := json.NewDecoder(io.LimitReader(resp.Body, 4096))

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		var sent struct {
			ID string `json:"id"`
		}
		if err := decoder.Decode(&sent); err != nil || sent.ID == "" {
			result.retry = true
			return result
		}
		result.providerID = sent.ID

	case resp.StatusCode == http.StatusConflict:
		var conflict struct {
			Name string `json:"name"`
		}
		err := decoder.Decode(&conflict)
		result.retry = err != nil || conflict.Name == "concurrent_idempotent_requests"

	default:
		result.retry = resp.StatusCode >= 500 ||
			resp.StatusCode == http.StatusRequestTimeout ||
			resp.StatusCode == http.StatusTooManyRequests
	}

	return result
}

func parseRetryAfter(value string) time.Duration {
	if seconds, err := strconv.ParseUint(value, 10, 32); err == nil {
		return time.Duration(seconds) * time.Second
	}
	if date, err := http.ParseTime(value); err == nil {
		return max(time.Until(date), 0)
	}
	return 0
}
