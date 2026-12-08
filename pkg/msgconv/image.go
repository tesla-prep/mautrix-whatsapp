// mautrix-whatsapp - A Matrix-WhatsApp puppeting bridge.
// Copyright (C) 2024 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

package msgconv

import (
	"bytes"
	"fmt"
	"image"
	"image/jpeg"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
)

func prepareImageForWhatsApp(data []byte, mime string, info *event.FileInfo) ([]byte, error) {
	switch mime {
	case "image/jpeg":
	case "image/webp", "image/png":
		decoded, _, err := image.Decode(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("%w: failed to decode %s image: %w", bridgev2.ErrMediaConvertFailed, mime, err)
		}
		var out bytes.Buffer
		if err = jpeg.Encode(&out, decoded, &jpeg.Options{Quality: 80}); err != nil {
			return nil, fmt.Errorf("%w: failed to encode JPEG image: %w", bridgev2.ErrMediaConvertFailed, err)
		}
		data = out.Bytes()
	default:
		return nil, fmt.Errorf("%w %s in image message", bridgev2.ErrUnsupportedMediaType, mime)
	}
	if cfg, err := jpeg.DecodeConfig(bytes.NewReader(data)); err == nil {
		info.Width, info.Height = cfg.Width, cfg.Height
	}
	return data, nil
}
