package captcha

import (
	"bytes"
	"encoding/base64"
	"image"
	"strings"
	"testing"
	"time"
)

func solution(a answer) Track {
	w := 300
	if a.mode == "ROTATE" {
		w = 242
	}
	start := time.Now().Add(-time.Second)
	tr := Track{Width: w, Height: 180, Start: start, Stop: start.Add(time.Second)}
	if a.mode == "WORD_IMAGE_CLICK" {
		for i, p := range a.clicks {
			tr.Points = append(tr.Points, Point{float64(p.X) / 2, float64(p.Y) / 2, int64((i + 1) * 210), "click"})
		}
	} else {
		x := float64(w) * a.cut
		tr.Points = []Point{{0, 0, 0, "down"}, {x / 2, 1, 284, "move"}, {x, 0, 982, "up"}}
	}
	return tr
}
func TestWidget(t *testing.T) {
	s := New()
	for _, m := range append(Modes, "RANDOM") {
		t.Run(m, func(t *testing.T) {
			q, e := s.Generate(m)
			if e != nil {
				t.Fatal(e)
			}
			a := s.challenges[q.ID]
			if s.Consume(q.ID) {
				t.Fatal("unverified secondary token")
			}
			bg, e := base64.StdEncoding.DecodeString(strings.SplitN(q.Picture.Background, ",", 2)[1])
			if e != nil {
				t.Fatal(e)
			}
			info, _, e := image.DecodeConfig(bytes.NewReader(bg))
			if e != nil || info.Width != 600 || info.Height != 360 {
				t.Fatal("background", e)
			}
			if (q.Picture.Template == nil) != (a.mode == "CONCAT") {
				t.Fatal("unexpected template")
			}
			data := solution(a)
			if !s.Verify(Request{q.ID, data}) || s.Verify(Request{q.ID, data}) || !s.Consume(q.ID) || s.Consume(q.ID) {
				t.Fatal("single-use flow")
			}
			a.deadline = time.Now().Add(time.Minute)
			s.challenges[q.ID] = a
			data.Points[len(data.Points)-1].X += 92
			if s.Verify(Request{q.ID, data}) || s.Verify(Request{q.ID, solution(a)}) {
				t.Fatal("incorrect or replayed challenge")
			}
			a.deadline = time.Now().Add(-time.Second)
			s.challenges[q.ID] = a
			if s.Verify(Request{q.ID, solution(a)}) {
				t.Fatal("expired challenge")
			}
			a.verified = true
			s.challenges[q.ID] = a
			if s.Consume(q.ID) {
				t.Fatal("expired secondary verification")
			}
		})
	}
}

func TestRandomSelectionCoversAllWidgets(t *testing.T) {
	for i, expected := range Modes {
		name := mode("RANDOM", func(n int) int {
			if n != 4 {
				t.Fatal(n)
			}
			return i
		})
		if name != expected {
			t.Fatal(name)
		}
	}
}
