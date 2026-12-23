package reports

import (
	"bytes"
	"errors"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/TaakoOfficial/waywatch/internal/analytics"
)

func pictureData(sections ...Section) *Data {
	loc := time.UTC
	from := time.Date(2026, 12, 14, 0, 0, 0, 0, loc)
	d := &Data{Name: "Weekly Summary", Title: "Weekly Summary", GeneratedAt: from.AddDate(0, 0, 7), AllServers: true,
		Period:  Period{From: from, To: from.AddDate(0, 0, 7), Timezone: "America/Chicago", Label: "Mon 14 Dec – Sun 20 Dec 2026"},
		Servers: []ServerRef{{ID: 1, Name: "Plex"}, {ID: 2, Name: "Silo"}}, Branding: Branding{ShowLogo: true, Footer: "Questions? Ask in #media."}, Sections: sections}
	d.Summary = &Summary{Summary: analytics.Summary{Plays: 2741, WatchedMS: 854*3600000 + 36*60000, UniqueUsers: 114, Completed: 1360, Transcode: 511}, PeakConcurrent: 34,
		Previous: &analytics.Summary{Plays: 2753, WatchedMS: 759 * 3600000, UniqueUsers: 98}}
	d.Trend = &Trend{Bucket: "day"}
	for i, n := range []int64{348, 363, 421, 390, 455, 402, 362} {
		d.Trend.Points = append(d.Trend.Points, analytics.Point{T: from.AddDate(0, 0, i).Add(6 * time.Hour).UnixMilli(), Plays: n, WatchedMS: n * 1100000})
	}
	titles := []string{"The Long Way Home", "A Very Long Movie Title That Cannot Possibly Fit in Half the Picture", "Пикник у обочины", "Amélie", "Late Arrival 🎬", "Sixth", "Seventh"}
	d.TopMovies, d.TopShows = &TopList{}, &TopList{}
	d.TopUsers, d.TopClients = &Ranking{}, &Clients{}
	for i, s := range titles {
		it := TopEntry{Title: s, ServerName: "Plex", Plays: int64(1200 / (i + 1)), WatchedMS: int64(9000000 / (i + 1)), Users: int64(20 - i)}
		d.TopMovies.Items, d.TopShows.Items = append(d.TopMovies.Items, it), append(d.TopShows.Items, it)
		u := analytics.Item{Label: s, Plays: it.Plays, WatchedMS: it.WatchedMS}
		d.TopUsers.Items = append(d.TopUsers.Items, u)
		d.TopClients.Clients, d.TopClients.Devices = append(d.TopClients.Clients, u), append(d.TopClients.Devices, u)
	}
	return d
}

// savePicture writes the picture for a look when WAYWATCH_PICTURE_DIR is set.
func savePicture(t *testing.T, name string, b []byte) {
	if dir := os.Getenv("WAYWATCH_PICTURE_DIR"); dir != "" {
		if err := os.WriteFile(dir+"/"+name+".png", b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRenderPicture(t *testing.T) {
	usual := []Section{SecSummary, SecTrend, SecTopMovies, SecTopShows, SecTopUsers}
	for name, secs := range map[string][]Section{"usual": usual, "clients": append(usual, SecTopClients), "one": {SecTopUsers}} {
		b, err := RenderPicture(pictureData(secs...))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		cfg, err := png.DecodeConfig(bytes.NewReader(b))
		if err != nil || cfg.Width != picWidth*picScale || cfg.Height < 200 || cfg.Height > 3*cfg.Width || len(b) > 1<<20 {
			t.Fatalf("%s: %+v, %d bytes, %v", name, cfg, len(b), err)
		}
		savePicture(t, name, b)
	}
}

func TestPictureTrendShapes(t *testing.T) {
	for name, n := range map[string]int{"hours": 24, "month": 31, "none": 0} {
		d := pictureData(SecTrend)
		pts := d.Trend.Points
		d.Trend.Points = nil
		if name == "hours" {
			d.Trend.Bucket = "hour"
		}
		for i := range n {
			p := pts[i%len(pts)]
			step := 24 * time.Hour
			if name == "hours" {
				step = time.Hour
			}
			p.T = d.Period.From.Add(time.Duration(i) * step).UnixMilli()
			d.Trend.Points = append(d.Trend.Points, p)
		}
		b, err := RenderPicture(d)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		savePicture(t, name, b)
	}
}

func TestMessagePicture(t *testing.T) {
	d := pictureData(SecSummary)
	m, err := Message(d)
	if err != nil || m.Picture == nil || !strings.HasSuffix(m.Picture.Name, ".png") || !strings.Contains(m.Picture.Alt, "Plays: 2,741") {
		t.Fatalf("picture = %+v, %v", m.Picture, err)
	}
	off := false
	d.Branding.ChatPicture = &off
	if m, _ = Message(d); m.Picture != nil || m.PictureNote != "" {
		t.Fatal("picture although turned off")
	}
	d.Branding.ChatPicture = nil
	d.Title = "週報"
	if m, _ = Message(d); m.Picture != nil || !strings.HasPrefix(m.PictureNote, "Sent as text") || m.Text == "" {
		t.Fatalf("note = %q", m.PictureNote)
	}
}

// TestPictureOfARealReport draws every section, with posters.
func TestPictureOfARealReport(t *testing.T) {
	h := newHarness(t)
	h.seed()
	in := Input{Name: "All", Sections: allSections(), Schedule: Schedule{Frequency: Weekly}}
	p, err := h.svc.CurrentPeriod(in)
	if err != nil {
		t.Fatal(err)
	}
	d, err := h.svc.Build(h.ctx, in, p, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := RenderPicture(d)
	if err != nil {
		t.Fatal(err)
	}
	savePicture(t, "all", b)
}

func TestPicturePosters(t *testing.T) {
	d := pictureData(SecRecentlyAdded)
	im := image.NewRGBA(image.Rect(0, 0, 120, 180))
	draw.Draw(im, im.Bounds(), image.NewUniform(color.RGBA{0x80, 0x20, 0x60, 0xff}), image.Point{}, draw.Src)
	var b bytes.Buffer
	if err := png.Encode(&b, im); err != nil {
		t.Fatal(err)
	}
	r := RecentServer{ServerID: 1, ServerName: "Plex", Available: true, Total: 14, MovieCount: 12}
	d.posters = map[string]*poster{}
	for i := range 12 {
		id := strconv.Itoa(i)
		r.Movies = append(r.Movies, RecentItem{Title: "New Movie " + id, ImageID: id, AddedAt: d.Period.From})
		if i != 2 {
			d.posters[posterKey(1, id)] = &poster{ContentType: "image/png", Data: b.Bytes()}
		}
	}
	d.posters[posterKey(1, "5")] = &poster{ContentType: "image/png", Data: []byte("not an image")}
	d.Recent = &Recent{Servers: []RecentServer{r}}
	out, err := RenderPicture(d)
	if err != nil {
		t.Fatal(err)
	}
	got, err := png.Decode(bytes.NewReader(out))
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for y := range got.Bounds().Dy() {
		if r, g, bl, _ := got.At((picPad+picPosterW/2)*picScale, y).RGBA(); r>>8 == 0x80 && g>>8 == 0x20 && bl>>8 == 0x60 {
			found = true
		}
	}
	if !found {
		t.Fatal("the poster is not in the picture")
	}
	savePicture(t, "posters", out)
}

func TestPictureRefusesScriptsItCannotDraw(t *testing.T) {
	d := pictureData(SecTopMovies)
	d.TopMovies.Items[0].Title = "千と千尋の神隠し"
	if _, err := RenderPicture(d); !errors.Is(err, ErrPictureText) {
		t.Fatalf("err = %v", err)
	}
	// A title that is cut off anyway does not matter.
	d = pictureData(SecSummary, SecTopMovies)
	d.TopMovies.Items[6].Title = "千と千尋の神隠し"
	if _, err := RenderPicture(d); err != nil {
		t.Fatal(err)
	}
}
