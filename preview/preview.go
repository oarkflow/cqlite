// Package preview makes thumbnails of images and short text previews of
// documents. Inputs are untrusted: pixel dimensions are checked before an image
// is decoded.
package preview

import (
	"bytes"
	"errors"
	"image"
	"image/color"
	_ "image/gif"
	_ "image/jpeg"
	"image/png"
	"unicode/utf8"

	"github.com/oarkflow/cqlite/extract"
)

var ErrTooLarge = errors.New("preview: image is too large")

// maxPixels bounds the memory a small, highly compressed file can demand.
const maxPixels = 50_000_000

// Thumbnail returns a PNG of a PNG, JPEG or GIF image scaled to fit max×max.
// Smaller images keep their size.
func Thumbnail(data []byte, max int) ([]byte, error) {
	if max < 1 || max > 2048 {
		return nil, errors.New("preview: size must be 1 to 2048")
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	if cfg.Width <= 0 || cfg.Height <= 0 || cfg.Width > maxPixels/cfg.Height {
		return nil, ErrTooLarge
	}
	src, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	if w > max || h > max {
		if w >= h {
			w, h = max, h*max/w
		} else {
			w, h = w*max/h, max
		}
	}
	w, h = atLeast1(w), atLeast1(h)
	dst := image.NewRGBA64(image.Rect(0, 0, w, h))
	for y := range h {
		y0, y1 := b.Min.Y+y*b.Dy()/h, b.Min.Y+(y+1)*b.Dy()/h
		for x := range w {
			x0, x1 := b.Min.X+x*b.Dx()/w, b.Min.X+(x+1)*b.Dx()/w
			var r, g, bl, a, n uint64
			for sy := y0; sy < y1; sy++ {
				for sx := x0; sx < x1; sx++ {
					cr, cg, cb, ca := src.At(sx, sy).RGBA()
					r, g, bl, a, n = r+uint64(cr), g+uint64(cg), bl+uint64(cb), a+uint64(ca), n+1
				}
			}
			dst.SetRGBA64(x, y, color.RGBA64{R: uint16(r / n), G: uint16(g / n), B: uint16(bl / n), A: uint16(a / n)})
		}
	}
	var out bytes.Buffer
	err = png.Encode(&out, dst)
	return out.Bytes(), err
}

func atLeast1(n int) int {
	if n < 1 {
		return 1
	}
	return n
}

// Text returns up to n runes of a document's text.
func Text(name string, data []byte, n int) (string, error) {
	text, err := extract.Text(name, data, extract.Limits{})
	if err != nil || n < 0 || utf8.RuneCountInString(text) <= n {
		return text, err
	}
	return string([]rune(text)[:n]) + "…", nil
}
