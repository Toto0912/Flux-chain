package captcha

import (
	"bytes"
	"embed"
	"encoding/base64"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"math"
	"sync"

	"golang.org/x/image/draw"
	"golang.org/x/image/font"
	"golang.org/x/image/font/opentype"
	"golang.org/x/image/math/fixed"
)

//go:embed assets/bgimages/*.jpg assets/slide/*/*.png assets/fonts/*
var files embed.FS

const (
	width  = 600
	height = 360
)

func picture(m image.Image, transparent bool) (string, error) {
	var buf bytes.Buffer
	typ := "jpeg"
	var err error
	if transparent {
		typ = "png"
		err = png.Encode(&buf, m)
	} else {
		err = jpeg.Encode(&buf, m, &jpeg.Options{Quality: 88})
	}
	if err != nil {
		return "", err
	}
	return "data:image/" + typ + ";base64," + base64.StdEncoding.EncodeToString(buf.Bytes()), nil
}
func render(kind string) (Picture, answer, error) {
	p := Picture{Type: kind, Width: width, Height: height, BackgroundTag: "default"}
	a := answer{mode: kind}
	b, err := files.ReadFile(fmt.Sprintf("assets/bgimages/%d.jpg", 1+random(26)))
	if err != nil {
		return p, a, err
	}
	src, _, err := image.Decode(bytes.NewReader(b))
	if err != nil {
		return p, a, err
	}
	bg := image.NewRGBA(image.Rect(0, 0, width, height))
	draw.CatmullRom.Scale(bg, bg.Bounds(), src, src.Bounds(), draw.Src, nil)
	var tpl *image.RGBA
	tag := "default"
	switch kind {
	case "SLIDER":
		tpl, a.cut, err = puzzle(bg)
		p.TemplateTag = &tag
	case "CONCAT":
		cut, line := 120+random(336), 105+random(150)
		// The widget scrolls the top strip and exposes the bottom underneath.
		p.Data = map[string]int{"randomY": height - line}
		a.cut = float64(cut) / width
		original := append([]byte(nil), bg.Pix...)
		for y := 0; y < line; y++ {
			row := original[y*bg.Stride : (y+1)*bg.Stride]
			dst := bg.Pix[y*bg.Stride : (y+1)*bg.Stride]
			n := copy(dst, row[cut*4:])
			copy(dst[n:], row[:cut*4])
		}
	case "ROTATE":
		a.cut = float64(42+random(276)) / 360
		tpl = disk(bg, a.cut)
		p.TemplateTag = &tag
	case "WORD_IMAGE_CLICK":
		tpl, a.clicks, err = words(bg)
	default:
		return p, a, ErrInvalid
	}
	if err != nil {
		return p, a, err
	}
	if tpl != nil {
		raw, err := picture(tpl, true)
		if err != nil {
			return p, a, err
		}
		w, h := tpl.Bounds().Dx(), tpl.Bounds().Dy()
		p.Template = &raw
		p.TemplateWidth = &w
		p.TemplateHeight = &h
	}
	p.Background, err = picture(bg, false)
	return p, a, err
}
func puzzle(bg *image.RGBA) (*image.RGBA, float64, error) {
	shape := 1 + random(10)
	borderRaw, err := files.ReadFile(fmt.Sprintf("assets/slide/%d/1.png", shape))
	if err != nil {
		return nil, 0, err
	}
	border, err := png.Decode(bytes.NewReader(borderRaw))
	if err != nil {
		return nil, 0, err
	}
	raw, err := files.ReadFile(fmt.Sprintf("assets/slide/%d/2.png", shape))
	if err != nil {
		return nil, 0, err
	}
	mask, err := png.Decode(bytes.NewReader(raw))
	if err != nil {
		return nil, 0, err
	}
	x, y := 130+random(322), 15+random(215)
	tile := image.NewRGBA(image.Rect(0, 0, 110, height))
	rect := image.Rect(0, y, 110, y+110)
	draw.DrawMask(tile, rect, bg, image.Pt(x, y), mask, image.Point{}, draw.Src)
	draw.Draw(tile, rect, border, image.Point{}, draw.Over)
	draw.DrawMask(bg, rect.Add(image.Pt(x, 0)), image.NewUniform(color.NRGBA{0, 0, 0, 165}), image.Point{}, mask, image.Point{}, draw.Over)
	return tile, float64(x) / width, nil
}
func disk(bg *image.RGBA, fraction float64) *image.RGBA {
	tile := image.NewRGBA(image.Rect(0, 0, 200, height))
	sin, cos := math.Sincos(fraction * 2 * math.Pi)
	for y := -99; y <= 99; y++ {
		for x := -99; x <= 99; x++ {
			if x*x+y*y > 99*99 {
				continue
			}
			dx := int(math.Round(float64(x)*cos - float64(y)*sin))
			dy := int(math.Round(float64(x)*sin + float64(y)*cos))
			tile.SetRGBA(x+100, y+180, bg.RGBAAt(dx+300, dy+180))
		}
	}
	for y := -99; y <= 99; y++ {
		for x := -99; x <= 99; x++ {
			if x*x+y*y <= 99*99 {
				bg.SetRGBA(x+300, y+180, color.RGBA{25, 25, 25, 255})
			}
		}
	}
	return tile
}

var typeface = sync.OnceValues(func() (*opentype.Font, error) {
	data, err := files.ReadFile("assets/fonts/NotoSansSC.ttf")
	if err != nil {
		return nil, err
	}
	return opentype.Parse(data)
})

func words(bg *image.RGBA) (*image.RGBA, []image.Point, error) {
	f, err := typeface()
	if err != nil {
		return nil, nil, err
	}
	face, err := opentype.NewFace(f, &opentype.FaceOptions{Size: 49, DPI: 72, Hinting: font.HintingFull})
	if err != nil {
		return nil, nil, err
	}
	defer face.Close()
	template := image.NewRGBA(image.Rect(0, 0, 286, 76))
	characters := []rune("春夏秋冬微风明月大江山河湖海松柏清泉小雨飞燕荷叶田园白云花开天空海洋林果星光青草彩虹银杏红茶流水音符远方枫树朝阳竹影真心蓝雪平安喜悦斑马布谷长城古桥晨露")
	var points []image.Point
	for i := 0; i < 6; i++ {
		j := random(len(characters))
		ch := string(characters[j])
		characters = append(characters[:j], characters[j+1:]...)
		var center image.Point
		for {
			center = image.Pt(48+random(width-96), 48+random(height-96))
			overlap := false
			for _, p := range points {
				d := center.Sub(p)
				if d.X*d.X+d.Y*d.Y < 92*92 {
					overlap = true
					break
				}
			}
			if !overlap {
				break
			}
		}
		points = append(points, center)
		d := font.Drawer{Dst: bg, Face: face}
		for _, off := range []image.Point{{-3, 0}, {3, 0}, {0, -3}, {0, 3}, {0, 0}} {
			d.Src = image.NewUniform(color.RGBA{24, 39, 51, 255})
			if off == (image.Point{}) {
				d.Src = image.White
			}
			d.Dot = fixed.P(center.X-24+off.X, center.Y+19+off.Y)
			d.DrawString(ch)
		}
		if i < 4 {
			d.Dst = template
			d.Src = image.NewUniform(color.RGBA{25, 53, 72, 255})
			d.Dot = fixed.P(9+i*72, 56)
			d.DrawString(ch)
		}
	}
	return template, points[:4], nil
}
