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
