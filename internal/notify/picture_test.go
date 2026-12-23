package notify

import (
	"encoding/json"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

const fakePNG = "\x89PNG\r\n\x1a\nfake"

func pictureMessage() *Message {
	m := sampleMessage()
	m.Picture = &Picture{Name: "report.png", Alt: "Plays: 3", Data: []byte(fakePNG)}
	return m
}

// formParts reads a multipart request into its parts by name.
func formParts(t *testing.T, c captured) map[string]string {
	t.Helper()
	_, p, err := mime.ParseMediaType(c.header.Get("Content-Type"))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	r := multipart.NewReader(strings.NewReader(string(c.body)), p["boundary"])
	for {
		part, err := r.NextPart()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(part)
		out[part.FormName()] = string(b)
		if part.FileName() != "" {
			out[part.FormName()+" file"] = part.FileName() + " " + part.Header.Get("Content-Type")
		}
	}
}

func TestDiscordPicture(t *testing.T) {
	rec := newRecorder(t, 200, `{"id":"1"}`, nil)
	d := mustDriver(t, KindDiscord, `{}`, map[string]string{"webhook_url": rec.srv.URL + "/api/webhooks/1/x"}).(*discordDriver)
	m := pictureMessage()
	if err := d.sendPicture(t.Context(), http.DefaultClient, renderMessage(m, d), m.Picture); err != nil {
		t.Fatal(err)
	}
	f := formParts(t, rec.last(t))
	if f["files[0]"] != fakePNG || f["files[0] file"] != "report.png image/png" {
		t.Fatalf("file part %q %q", f["files[0]"], f["files[0] file"])
	}
	p := decodeBody(t, []byte(f["payload_json"]))
	att := p["attachments"].([]any)[0].(map[string]any)
	if p["content"] != "**Weekly <report>**" || p["embeds"] != nil || p["allowed_mentions"] == nil || att["filename"] != "report.png" || att["description"] != "Plays: 3" {
		t.Fatalf("payload %v", p)
	}
}

func TestTelegramPicture(t *testing.T) {
	rec := newRecorder(t, 200, `{"ok":true}`, nil)
	d := mustDriver(t, KindTelegram, `{"chat_id":"-5","parse_mode":"HTML","message_thread_id":7,"api_base_url":"`+rec.srv.URL+`"}`, map[string]string{"bot_token": "1:x"}).(*telegramDriver)
	m := pictureMessage()
	if err := d.sendPicture(t.Context(), http.DefaultClient, renderMessage(m, d), m.Picture); err != nil {
		t.Fatal(err)
	}
	c := rec.last(t)
	f := formParts(t, c)
	if c.path != "/bot1:x/sendPhoto" || f["photo"] != fakePNG || f["chat_id"] != "-5" || f["message_thread_id"] != "7" ||
		f["parse_mode"] != "HTML" || f["caption"] != "Weekly &lt;report&gt;" {
		t.Fatalf("%s %v", c.path, f)
	}
}

// slackServer imitates the webhook and the three upload steps. fail names a
// method that answers with the given error.
type slackServer struct {
	mu    sync.Mutex
	calls []string
	form  map[string]url.Values
	fail  map[string]string
	bytes string
	text  string
}

func newSlackServer(t *testing.T) (*slackServer, string) {
	s := &slackServer{form: map[string]url.Values{}, fail: map[string]string{}}
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.calls = append(s.calls, r.URL.Path)
		body, _ := io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/hook":
			s.text = string(body)
			_, _ = io.WriteString(w, "ok")
			return
		case "/upload":
			if r.Header.Get("Authorization") != "" {
				t.Error("the bot token was sent to the upload address")
			}
			s.bytes = string(body)
			_, _ = io.WriteString(w, "OK - 12")
			return
		}
		if r.Header.Get("Authorization") != "Bearer xoxb-secret-token" {
			t.Errorf("authorization %q", r.Header.Get("Authorization"))
		}
		method := strings.TrimPrefix(r.URL.Path, "/api/")
		s.form[method], _ = url.ParseQuery(string(body))
		if e := s.fail[method]; e != "" {
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": e})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "upload_url": srv.URL + "/upload", "file_id": "F1"})
	}))
	old := slackAPI
	slackAPI = srv.URL + "/api"
	t.Cleanup(func() { slackAPI = old; srv.Close() })
	return s, srv.URL
}

// toTestServer sends requests for hooks.slack.com to the test server, because
// a saved webhook address must be https.
type toTestServer struct{ base string }

func (tr toTestServer) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host == "hooks.slack.com" {
		r = r.Clone(r.Context())
		u, err := url.Parse(tr.base + "/hook")
		if err != nil {
			return nil, err
		}
		r.URL, r.Host = u, u.Host
	}
	return http.DefaultTransport.RoundTrip(r)
}

func slackChannel(h *harness, base string, bot bool) int64 {
	h.s.hc = &http.Client{Transport: toTestServer{base}}
	cfg, sec := `{}`, map[string]string{"webhook_url": "https://hooks.slack.com/services/x"}
	name := "slack text"
	if bot {
		name, cfg, sec["bot_token"] = "slack", `{"channel_id":"C0123456789"}`, "xoxb-secret-token"
	}
	return h.channel(name, KindSlack, cfg, sec, nil)
}

func TestSlackPicture(t *testing.T) {
	h := newHarness(t)
	h.s.now = time.Now
	s, base := newSlackServer(t)
	res := h.s.DeliverMessage(h.ctx, slackChannel(h, base, true), pictureMessage(), 1)
	if !res.OK || res.Note != "" {
		t.Fatalf("%+v", res)
	}
	if got := strings.Join(s.calls, " "); got != "/api/files.getUploadURLExternal /upload /api/files.completeUploadExternal" {
		t.Fatalf("calls %s", got)
	}
	a, b := s.form["files.getUploadURLExternal"], s.form["files.completeUploadExternal"]
	if a.Get("filename") != "report.png" || a.Get("length") != "12" || a.Get("alt_txt") != "Plays: 3" || s.bytes != fakePNG {
		t.Fatalf("upload %v %q", a, s.bytes)
	}
	if b.Get("channel_id") != "C0123456789" || b.Get("initial_comment") != "*Weekly &lt;report&gt;*" || !strings.Contains(b.Get("files"), `"id":"F1"`) {
		t.Fatalf("complete %v", b)
	}
}

func TestPictureFallsBackToText(t *testing.T) {
	h := newHarness(t)
	h.s.now = time.Now
	s, base := newSlackServer(t)
	withBot := slackChannel(h, base, true)
	s.fail["files.completeUploadExternal"] = "not_in_channel"
	res := h.s.DeliverMessage(h.ctx, withBot, pictureMessage(), 3)
	if !res.OK || res.Attempts != 1 || !strings.Contains(res.Note, "/invite") || !strings.Contains(s.text, "Plays: 3") {
		t.Fatalf("%+v, text %q", res, s.text)
	}
	s.text = ""
	res = h.s.DeliverMessage(h.ctx, slackChannel(h, base, false), pictureMessage(), 1)
	if !res.OK || !strings.Contains(res.Note, "bot token") || !strings.Contains(s.text, "Plays: 3") {
		t.Fatalf("without a token: %+v", res)
	}
	m := sampleMessage()
	m.PictureNote = "Sent as text: no glyphs."
	if res = h.s.DeliverMessage(h.ctx, withBot, m, 1); !res.OK || res.Note != m.PictureNote {
		t.Fatalf("no picture: %+v", res)
	}
	// Channels that never show pictures get no note about one.
	h.s.hc = http.DefaultClient
	rec := newRecorder(t, 200, "", nil)
	id := h.channel("hook", KindWebhook, `{}`, map[string]string{"url": rec.srv.URL}, nil)
	if res = h.s.DeliverMessage(h.ctx, id, pictureMessage(), 1); !res.OK || res.Note != "" {
		t.Fatalf("webhook: %+v", res)
	}
	bad := pictureMessage()
	bad.Picture.Data = []byte("<svg>")
	if res = h.s.DeliverMessage(h.ctx, id, bad, 1); res.OK {
		t.Fatal("accepted something that is not a PNG")
	}
}

func TestSlackPictureSettings(t *testing.T) {
	hook := "https://hooks.slack.com/services/x"
	for _, tc := range []struct {
		cfg, token string
		ok         bool
	}{
		{`{}`, "", true},
		{`{"channel_id":"C0123456789"}`, "xoxb-1-a", true},
		{`{"channel_id":"C0123456789"}`, "", false},
		{`{}`, "xoxb-1-a", false},
		{`{"channel_id":"#media"}`, "xoxb-1-a", false},
		{`{"channel_id":"C0123456789"}`, "xoxp-1-a", false},
	} {
		sec := map[string]string{"webhook_url": hook}
		if tc.token != "" {
			sec["bot_token"] = tc.token
		}
		if err := mustDriver(t, KindSlack, tc.cfg, sec).validate(); (err == nil) != tc.ok {
			t.Errorf("%s token %q: %v", tc.cfg, tc.token, err)
		}
	}
}
