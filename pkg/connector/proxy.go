package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"maunium.net/go/mautrix"
)

// TODO move proxy stuff to mautrix-go

type respGetProxy struct {
	ProxyURL string `json:"proxy_url"`
}

func parseProxy(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || (u.Scheme != "socks5" && u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("invalid WhatsApp proxy address")
	}
	return u, nil
}

func (wa *WhatsAppConnector) getProxy(ctx context.Context, reason, login, owner string) (string, error) {
	if login != "" {
		if route := wa.Config.LoginProxies[strings.TrimPrefix(login, "+")]; route != "" {
			return route, nil
		}
	}
	if route := wa.Config.LoginProxies[owner]; route != "" {
		return route, nil
	}
	if wa.Config.GetProxyURL == "" {
		return wa.Config.Proxy, nil
	}
	parsed, err := url.Parse(wa.Config.GetProxyURL)
	if err != nil {
		return "", fmt.Errorf("failed to parse address: %w", err)
	}
	q := parsed.Query()
	q.Set("reason", reason)
	parsed.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return "", fmt.Errorf("failed to prepare request: %w", err)
	}
	req.Header.Set("User-Agent", mautrix.DefaultUserAgent)
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return "", fmt.Errorf("failed to send request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 || resp.StatusCode < 200 {
		return "", fmt.Errorf("unexpected status code %d", resp.StatusCode)
	}
	var respData respGetProxy
	err = json.NewDecoder(resp.Body).Decode(&respData)
	if err != nil {
		return "", fmt.Errorf("failed to decode response: %w", err)
	}
	return respData.ProxyURL, nil
}

type proxyPurpose int

const (
	proxyConnect proxyPurpose = iota
	proxyLogin
	proxyBackground
)

func (wa *WhatsAppConnector) updateProxy(ctx context.Context, client *whatsmeow.Client, purpose proxyPurpose, login, owner string) error {
	if wa.Config.ProxyTunnel {
		if purpose == proxyLogin {
			if err := wa.Config.setLoginTunnel(client, purpose, login, owner); err != nil {
				return err
			}
		} else if _, ok := wa.Config.tunnelSources[login]; !ok {
			return errors.New("missing dedicated WhatsApp tunnel route")
		}
		if purpose != proxyBackground {
			wa.firstClientConnectOnce.Do(func() { wa.onFirstClientConnect(nil) })
		}
		return nil
	}
	if wa.Config.ProxyOnlyLogin && purpose != proxyLogin {
		if purpose == proxyConnect {
			wa.firstClientConnectOnce.Do(func() { wa.onFirstClientConnect(nil) })
		}
		return nil
	}
	reason := "connect"
	if purpose == proxyLogin {
		reason = "login"
	}
	proxy, err := wa.getProxy(ctx, reason, login, owner)
	if err != nil {
		return errors.New("failed to get WhatsApp proxy address")
	}
	var route *url.URL
	if proxy != "" {
		route, err = parseProxy(proxy)
		if err != nil {
			return err
		}
		if err = client.SetProxyAddress(proxy, whatsmeow.SetProxyOptions{
			OnlyLogin: wa.Config.ProxyOnlyLogin,
			NoMedia:   wa.Config.ProxyOnlyLogin,
		}); err != nil {
			return errors.New("failed to set WhatsApp proxy")
		}
		zerolog.Ctx(ctx).Debug().Msg("Enabled proxy")
	} else if wa.Config.GetProxyURL != "" {
		return errors.New("proxy provider returned no address")
	}
	if purpose != proxyBackground {
		wa.firstClientConnectOnce.Do(func() { wa.onFirstClientConnect(route) })
	}
	return nil
}
