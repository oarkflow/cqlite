package preview

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"image"
	"image/color"
	"image/png"
	"testing"
)

func TestThumbnail(t *testing.T) {
	img := image.NewRGBA(image.Rect(0, 0, 400, 100))
	for x := range 400 {
		for y := range 100 {
			img.Set(x, y, color.RGBA{R: 200, A: 255})
		}
	}
	var b bytes.Buffer
	png.Encode(&b, img)
	out, err := Thumbnail(b.Bytes(), 100)
	if err != nil {
		t.Fatal(err)
	}
	got, err := png.Decode(bytes.NewReader(out))
	if err != nil || got.Bounds().Dx() != 100 || got.Bounds().Dy() != 25 {
		t.Fatal(got.Bounds(), err)
	}
	if r, _, _, _ := got.At(50, 12).RGBA(); r>>8 != 200 {
		t.Fatal(r >> 8)
	}
	// A header claiming a huge image is refused before decoding.
	bomb := append([]byte(nil), b.Bytes()...)
	binary.BigEndian.PutUint32(bomb[16:], 100_000)
	binary.BigEndian.PutUint32(bomb[20:], 100_000)
	binary.BigEndian.PutUint32(bomb[29:], crc32.ChecksumIEEE(bomb[12:29]))
	if _, err := Thumbnail(bomb, 100); err != ErrTooLarge {
		t.Fatal(err)
	}
	if s, err := Text("a.txt", []byte("héllo world"), 4); err != nil || s != "héll…" {
		t.Fatal(s, err)
	}
}
