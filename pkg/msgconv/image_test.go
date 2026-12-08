package msgconv

import (
	"bytes"
	"image"
	"image/jpeg"
	"image/png"
	"testing"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"maunium.net/go/mautrix/event"
)

func TestWhatsAppImageUsesMediaPixelDimensions(t *testing.T) {
	const width, height = 481, 472
	imageBytes := image.NewRGBA(image.Rect(0, 0, width, height))
	for _, tc := range []struct {
		mime         string
		matrixWidth  int
		matrixHeight int
		caption      string
	}{
		{"image/png", width / 2, height / 2, "Photo caption"},
		{"image/jpeg", width, height, ""},
	} {
		t.Run(tc.mime, func(t *testing.T) {
			var src bytes.Buffer
			var err error
			if tc.mime == "image/png" {
				err = png.Encode(&src, imageBytes)
			} else {
				err = jpeg.Encode(&src, imageBytes, nil)
			}
			if err != nil {
				t.Fatal(err)
			}

			content := &event.MessageEventContent{
				MsgType:  event.MsgImage,
				Body:     tc.caption,
				FileName: "photo",
				Info:     &event.FileInfo{Width: tc.matrixWidth, Height: tc.matrixHeight},
			}
			if tc.caption == "" {
				content.Body = content.FileName
			}
			data, err := prepareImageForWhatsApp(src.Bytes(), tc.mime, content.Info)
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := jpeg.DecodeConfig(bytes.NewReader(data))
			if err != nil || cfg.Width != width || cfg.Height != height {
				t.Fatalf("uploaded JPEG: got %dx%d, err=%v; want %dx%d", cfg.Width, cfg.Height, err, width, height)
			}
			thumb, err := createThumbnail(data, false)
			if err != nil {
				t.Fatal(err)
			}
			message := (&MessageConverter{}).constructMediaMessage(t.Context(), content, &event.Event{}, &whatsmeow.UploadResponse{}, thumb, &waE2E.ContextInfo{}, "image/jpeg")
			photo := message.GetImageMessage()
			if photo == nil || photo.GetCaption() != tc.caption || photo.GetMimetype() != "image/jpeg" || !bytes.Equal(photo.GetJPEGThumbnail(), thumb) {
				t.Fatal("expected an image message with the original caption and separate JPEG thumbnail")
			}
			if photo.GetWidth() != width || photo.GetHeight() != height {
				t.Fatalf("WhatsApp image metadata: got %dx%d; want %dx%d", photo.GetWidth(), photo.GetHeight(), width, height)
			}
		})
	}
}

func TestWhatsAppKeepsOrientedJPEGDimensions(t *testing.T) {
	const width, height = 96, 64
	var jpegData bytes.Buffer
	if err := jpeg.Encode(&jpegData, image.NewRGBA(image.Rect(0, 0, width, height)), nil); err != nil {
		t.Fatal(err)
	}
	exif := "\xff\xe1\x00\x22Exif\x00\x00II\x2a\x00\x08\x00\x00\x00" +
		"\x01\x00\x12\x01\x03\x00\x01\x00\x00\x00\x06\x00\x00\x00\x00\x00\x00\x00"
	src := jpegData.Bytes()
	portrait := append([]byte("\xff\xd8"+exif), src[2:]...)
	info := &event.FileInfo{Width: height, Height: width}
	data, err := prepareImageForWhatsApp(portrait, "image/jpeg", info)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, portrait) {
		t.Fatal("original JPEG bytes changed")
	}
	if info.Width != height || info.Height != width {
		t.Fatalf("JPEG display dimensions: got %dx%d; want %dx%d", info.Width, info.Height, height, width)
	}
}
