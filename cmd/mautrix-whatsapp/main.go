package main

import (
	"fmt"
	"os"

	"maunium.net/go/mautrix/bridgev2/matrix/mxmain"

	"go.mau.fi/mautrix-whatsapp/pkg/connector"
)

// Information to find out exactly which commit the bridge was built from.
// These are filled at build time with the -X linker flag.
var (
	Tag       = "unknown"
	Commit    = "unknown"
	BuildTime = "unknown"
)

var m = mxmain.BridgeMain{
	Name:        "mautrix-whatsapp",
	URL:         "https://github.com/mautrix/whatsapp",
	Description: "A Matrix-WhatsApp puppeting bridge.",
	Version:     "26.12.0",
	SemCalVer:   true,
	Connector:   wa,
}

var wa = &connector.WhatsAppConnector{}

func main() {
	if len(os.Args) == 4 && os.Args[1] == "--prepare-tunnel" {
		if err := connector.PrepareTunnel(os.Args[2], os.Args[3]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	m.InitVersion(Tag, Commit, BuildTime)
	wa.BridgeVersion = m.Version
	m.Run()
}
