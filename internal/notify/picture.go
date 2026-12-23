package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Picture is a PNG that chat channels show instead of a Message's text.
type Picture struct {
	Name string // file name, for example report.png
	Alt  string // plain-text description for screen readers
	Data []byte
}

const (
	maxPicture    = 8 << 20 // Telegram allows 10 MB, Discord more
	maxPictureAlt = 1000
)

func (p *Picture) validate() error {
	if !bytes.HasPrefix(p.Data, []byte("\x89PNG\r\n\x1a\n")) || len(p.Data) > maxPicture {
		return errors.New("invalid picture")
	}
	if p.Name == "" || strings.ContainsAny(p.Name, "\"\\/\r\n") {
		return errors.New("invalid picture name")
	}
	return nil
}

// pictureSender is implemented by drivers whose service can show a picture.
type pictureSender interface {
	// pictureUnavailable says why this channel's settings do not allow one;
	// empty when they do.
	pictureUnavailable() string
	sendPicture(ctx context.Context, hc *http.Client, r *Rendered, p *Picture) error
}

// multipartBody builds a form with text fields and one PNG.
func multipartBody(fields [][2]string, fileField string, p *Picture) (contentType string, body []byte, err error) {
	var b bytes.Buffer
	w := multipart.NewWriter(&b)
	for _, f := range fields {
		if err := w.WriteField(f[0], f[1]); err != nil {
			return "", nil, err
		}
	}
	part, err := w.CreatePart(textproto.MIMEHeader{
		"Content-Disposition": {fmt.Sprintf(`form-data; name="%s"; filename="%s"`, fileField, p.Name)},
		"Content-Type":        {"image/png"}})
	if err != nil {
		return "", nil, err
	}
	if _, err := part.Write(p.Data); err != nil {
		return "", nil, err
	}
	if err := w.Close(); err != nil {
		return "", nil, err
	}
	return w.FormDataContentType(), b.Bytes(), nil
}

// ---------------------------------------------------------------- Discord

func (d *discordDriver) pictureUnavailable() string { return "" }

// sendPicture posts the picture as an attachment. Discord shows an attachment
// larger than an image inside an embed.
func (d *discordDriver) sendPicture(ctx context.Context, hc *http.Client, r *Rendered, p *Picture) error {
	base := d.payload(r).(discordPayload)
	payload, err := json.Marshal(map[string]any{
		"username": base.Username, "avatar_url": base.AvatarURL, "allowed_mentions": base.AllowedMentions,
		"content":     truncateRunes("**"+r.Title+"**", 2000),
		"attachments": []any{map[string]any{"id": 0, "filename": p.Name, "description": truncateRunes(p.Alt, maxPictureAlt)}},
	})
	if err != nil {
		return permanentf("discord: encode payload: %v", err)
	}
	ct, body, err := multipartBody([][2]string{{"payload_json", string(payload)}}, "files[0]", p)
	if err != nil {
		return permanentf("discord: encode picture: %v", err)
	}
	return d.post(ctx, hc, ct, body)
}

// ---------------------------------------------------------------- Telegram

func (d *telegramDriver) pictureUnavailable() string { return "" }

func (d *telegramDriver) sendPicture(ctx context.Context, hc *http.Client, r *Rendered, p *Picture) error {
	fields := [][2]string{{"chat_id", d.cfg.ChatID}, {"caption", truncateRunes(r.Title, 1024)}}
	if d.cfg.ParseMode != "" {
		fields = append(fields, [2]string{"parse_mode", d.cfg.ParseMode})
	}
	if d.cfg.MessageThreadID != 0 {
		fields = append(fields, [2]string{"message_thread_id", strconv.FormatInt(d.cfg.MessageThreadID, 10)})
	}
	if d.cfg.DisableNotification {
		fields = append(fields, [2]string{"disable_notification", "true"})
	}
	ct, body, err := multipartBody(fields, "photo", p)
	if err != nil {
		return permanentf("telegram: encode picture: %v", err)
	}
	return d.call(ctx, hc, "sendPhoto", ct, body)
}

// ---------------------------------------------------------------- Slack

// slackAPI is replaced in tests.
var slackAPI = "https://slack.com/api"

var slackChannelID = regexp.MustCompile(`^[CGD][A-Z0-9]{5,20}$`)

func (d *slackDriver) pictureUnavailable() string {
	if d.token == "" {
		return "Sent as text: Slack webhooks cannot carry pictures. Add a bot token and a channel ID to this Slack channel to get them."
	}
	return ""
}

// sendPicture uploads the picture with a bot token; incoming webhooks accept
// no files. https://docs.slack.dev/messaging/working-with-files
func (d *slackDriver) sendPicture(ctx context.Context, hc *http.Client, r *Rendered, p *Picture) error {
	var up struct {
		UploadURL string `json:"upload_url"`
		FileID    string `json:"file_id"`
	}
	if err := d.api(ctx, hc, "files.getUploadURLExternal", url.Values{"filename": {p.Name}, "length": {strconv.Itoa(len(p.Data))},
		"alt_txt": {truncateRunes(p.Alt, maxPictureAlt-1)}}, &up); err != nil {
		return err
	}
	u, err := validateURL("upload_url", up.UploadURL, !strings.HasPrefix(slackAPI, "http://"))
	if err != nil || up.FileID == "" {
		return permanentf("slack: files.getUploadURLExternal returned no upload address")
	}
	resp, err := postRaw(ctx, hc, "slack", u.String(), nil, "application/octet-stream", p.Data)
	if err != nil {
		return err
	}
	if resp.status != http.StatusOK {
		return httpFailure("slack: upload", resp, "", 0)
	}
	files, err := json.Marshal([]map[string]string{{"id": up.FileID, "title": p.Name}})
	if err != nil {
		return permanentf("slack: encode payload: %v", err)
	}
	return d.api(ctx, hc, "files.completeUploadExternal", url.Values{"files": {string(files)}, "channel_id": {d.cfg.ChannelID},
		"initial_comment": {"*" + r.Title + "*"}}, nil)
}

// slackHints explains the errors an owner can fix.
var slackHints = map[string]string{
	"missing_scope":     "the bot token needs the files:write scope; add it and reinstall the Slack app",
	"not_in_channel":    "the bot is not in the channel; invite it with /invite",
	"channel_not_found": "the channel ID is wrong, or the bot is not in that private channel",
	"invalid_auth":      "the bot token is not valid",
	"token_revoked":     "the bot token was revoked",
	"account_inactive":  "the bot token belongs to a deleted app or workspace",
}

// api calls a Slack Web API method. Slack reports most errors with HTTP 200.
func (d *slackDriver) api(ctx context.Context, hc *http.Client, method string, form url.Values, out any) error {
	resp, err := postRaw(ctx, hc, "slack", slackAPI+"/"+method, map[string]string{"Authorization": "Bearer " + d.token},
		"application/x-www-form-urlencoded", []byte(form.Encode()))
	if err != nil {
		return err
	}
	var body struct {
		OK    bool   `json:"ok"`
		Error string `json:"error"`
	}
	if resp.status != http.StatusOK || json.Unmarshal(resp.body, &body) != nil {
		return httpFailure("slack: "+method, resp, "", 0)
	}
	if body.OK {
		if out != nil {
			if err := json.Unmarshal(resp.body, out); err != nil {
				return permanentf("slack: %s: unexpected answer", method)
			}
		}
		return nil
	}
	if body.Error == "ratelimited" {
		return retryablef(parseRetryAfter(resp.header, time.Now()), "slack: %s: rate limited", method)
	}
	if h := slackHints[body.Error]; h != "" {
		return permanentf("slack: %s: %s", body.Error, h)
	}
	return permanentf("slack: %s: %s", method, excerpt([]byte(body.Error)))
}
