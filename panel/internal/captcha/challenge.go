// Package captcha implements the TAC control already bundled with the web UI.
// No verification coordinate, transform or secondary token is stored in SQL.
package captcha

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"image"
	"math"
	"math/big"
	"sync"
	"time"
)

var Modes = []string{"SLIDER", "WORD_IMAGE_CLICK", "ROTATE", "CONCAT"}
var ErrInvalid = errors.New("验证码校验失败")

type Picture struct {
	Type           string  `json:"type"`
	Background     string  `json:"backgroundImage"`
	Template       *string `json:"templateImage"`
	BackgroundTag  string  `json:"backgroundImageTag"`
	TemplateTag    *string `json:"templateImageTag"`
	Width          int     `json:"backgroundImageWidth"`
	Height         int     `json:"backgroundImageHeight"`
	TemplateWidth  *int    `json:"templateImageWidth"`
	TemplateHeight *int    `json:"templateImageHeight"`
	Data           any     `json:"data"`
}
type Challenge struct {
	ID      string  `json:"id"`
	Picture Picture `json:"captcha"`
}
type Point struct {
	X    float64 `json:"x"`
	Y    float64 `json:"y"`
	T    int64   `json:"t"`
	Type string  `json:"type"`
}
type Track struct {
	Width  int       `json:"bgImageWidth"`
	Height int       `json:"bgImageHeight"`
	Start  time.Time `json:"startTime"`
	Stop   time.Time `json:"stopTime"`
	Points []Point   `json:"trackList"`
}
type Request struct {
	ID   string `json:"id"`
	Data Track  `json:"data"`
}
type answer struct {
	deadline time.Time
	mode     string
	cut      float64
	clicks   []image.Point
	verified bool
}

type Service struct {
	mu         sync.Mutex
	challenges map[string]answer
	renders    chan struct{}
}

func New() *Service {
	return &Service{challenges: map[string]answer{}, renders: make(chan struct{}, 4)}
}

func random(n int) int {
	v, err := rand.Int(rand.Reader, big.NewInt(int64(n)))
	if err != nil {
		panic(err)
	}
	return int(v.Int64())
}
func mode(kind string, choose func(int) int) string {
	if kind == "" || kind == "RANDOM" {
		return Modes[choose(len(Modes))]
	}
	return kind
}
func (s *Service) Generate(kind string) (Challenge, error) {
	kind = mode(kind, random)
	select {
	case s.renders <- struct{}{}:
		defer func() { <-s.renders }()
	default:
		return Challenge{}, errors.New("验证码生成繁忙")
	}
	var x [16]byte
	if _, err := rand.Read(x[:]); err != nil {
		return Challenge{}, err
	}
	img, a, err := render(kind)
	if err != nil {
		return Challenge{}, err
	}
	id := kind + "_" + hex.EncodeToString(x[:])
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if len(s.challenges) > 256 {
		for k, c := range s.challenges {
			if !now.Before(c.deadline) {
				delete(s.challenges, k)
			}
		}
	}
	if len(s.challenges) >= 4096 {
		return Challenge{}, errors.New("请稍后重试")
	}
	a.deadline = now.Add(2 * time.Minute)
	s.challenges[id] = a
	return Challenge{id, img}, nil
}
func (s *Service) Verify(r Request) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.challenges[r.ID]
	if !ok || a.verified {
		return false
	}
	delete(s.challenges, r.ID)
	now := time.Now()
	if !now.Before(a.deadline) || !a.matches(r.Data) {
		return false
	}
	s.challenges[r.ID] = answer{verified: true, deadline: now.Add(120 * time.Second)}
	return true
}
func (s *Service) Consume(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.challenges[id]
	if ok && a.verified {
		delete(s.challenges, id)
		return time.Now().Before(a.deadline)
	}
	return false
}
func (a answer) matches(track Track) bool {
	pts := track.Points
	elapsed := track.Stop.Sub(track.Start)
	if track.Width < 100 || track.Width > 1200 || track.Height < 60 || track.Height > 720 || track.Start.IsZero() || elapsed <= 0 || elapsed > 2*time.Minute || len(pts) < 3 || len(pts) > 6000 {
		return false
	}
	var last int64
	clicks, moves := 0, 0
	for i, p := range pts {
		if p.T < last || p.T > elapsed.Milliseconds()+150 || math.Abs(p.X) > 4096 || math.Abs(p.Y) > 4096 {
			return false
		}
		last = p.T
		switch p.Type {
		case "click":
			if a.mode != "WORD_IMAGE_CLICK" || clicks >= len(a.clicks) {
				return false
			}
			target := a.clicks[clicks]
			if math.Hypot(p.X*width/float64(track.Width)-float64(target.X), p.Y*height/float64(track.Height)-float64(target.Y)) > 37 {
				return false
			}
			clicks++
		case "move":
			moves++
		case "down":
			if i != 0 || a.mode == "WORD_IMAGE_CLICK" {
				return false
			}
		case "up":
			if i != len(pts)-1 || a.mode == "WORD_IMAGE_CLICK" {
				return false
			}
		default:
			return false
		}
	}
	if a.mode == "WORD_IMAGE_CLICK" {
		return clicks == 4
	}
	if pts[0].Type != "down" || pts[len(pts)-1].Type != "up" || moves == 0 || last == 0 {
		return false
	}
	// TAC sends slider travel in CSS pixels. For ROTATE the width passed by
	// the client is the travel interval rather than the image width.
	fraction := pts[len(pts)-1].X / float64(track.Width)
	return math.Abs(fraction-a.cut) <= 0.021
}
