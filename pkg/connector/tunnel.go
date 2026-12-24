package connector

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"gopkg.in/yaml.v3"
)

// The container assigns a unique local source pair to each login. The same
// mapping feeds the TUN router and every socket created by the login client.
type tunnelSource struct {
	v4, v6 netip.Addr
}

func sourceFor(index int) tunnelSource {
	return tunnelSource{
		netip.AddrFrom4([4]byte{198, 19, byte(index >> 8), byte(index)}),
		netip.AddrFrom16([16]byte{0xfd, 0x57, 0x41, 0x01, 0, 1, 14: byte(index >> 8), 15: byte(index)}),
	}
}

func (c *Config) bridgeProxyURL() (string, error) {
	raw := c.BridgeProxy
	if key, ok := strings.CutPrefix(raw, "login:"); ok {
		raw = c.LoginProxies[key]
		if raw == "" {
			return "", errors.New("bridge_proxy refers to an unknown login")
		}
	}
	if raw != "" {
		if _, err := parseProxy(raw); err != nil {
			return "", err
		}
	}
	return raw, nil
}

func tunnelOutbound(raw, tag string) (map[string]any, error) {
	u, err := parseProxy(raw)
	if err != nil {
		return nil, err
	}
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	if err != nil || port == 0 || u.Scheme != "socks5" || net.ParseIP(u.Hostname()) == nil ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("proxy_tunnel requires socks5 URLs with an IP and port")
	}
	out := map[string]any{"type": "socks", "tag": tag, "version": "5", "server": u.Hostname(), "server_port": port}
	if u.User != nil {
		pass, ok := u.User.Password()
		if !ok || pass == "" || len(pass) > 255 || u.User.Username() == "" || len(u.User.Username()) > 255 {
			return nil, errors.New("invalid SOCKS5 authentication settings")
		}
		out["username"], out["password"] = u.User.Username(), pass
	}
	return out, nil
}

func (c *Config) tunnelPlan() (config []byte, addresses []byte, err error) {
	if !c.ProxyTunnel || c.ProxyOnlyLogin || c.GetProxyURL != "" || c.Proxy != "" {
		return nil, nil, errors.New("proxy_tunnel requires static login_proxies without proxy, get_proxy_url or proxy_only_login")
	}
	dns, err := netip.ParseAddr(c.TunnelDNS)
	if err != nil || !dns.IsGlobalUnicast() || dns.IsPrivate() || dns.Zone() != "" {
		return nil, nil, errors.New("set tunnel_dns to a reachable public DNS IP")
	}
	bridge, err := c.bridgeProxyURL()
	if err != nil || bridge == "" || len(c.LoginProxies) == 0 || len(c.LoginProxies) > 65534 {
		return nil, nil, errors.New("proxy_tunnel requires bridge_proxy and login_proxies")
	}
	common, err := tunnelOutbound(bridge, "bridge")
	if err != nil {
		return nil, nil, err
	}
	outbounds := []map[string]any{common}
	var rules []map[string]any
	var addrs strings.Builder
	c.tunnelSources = make(map[string]tunnelSource, len(c.LoginProxies))
	for i, key := range slices.Sorted(maps.Keys(c.LoginProxies)) {
		if key == "" || (!strings.HasPrefix(key, "@") && !isOnlyNumbers(key)) {
			return nil, nil, errors.New("use quoted digits or owner MXIDs for login_proxies")
		}
		src := sourceFor(i + 1)
		tag := fmt.Sprintf("route-%d", i+1)
		outbound, err := tunnelOutbound(c.LoginProxies[key], tag)
		if err != nil {
			return nil, nil, err
		}
		c.tunnelSources[key] = src
		fmt.Fprintln(&addrs, src.v4, src.v6)
		outbounds = append(outbounds, outbound)
		rules = append(rules, map[string]any{"source_ip_cidr": []string{src.v4.String() + "/32", src.v6.String() + "/128"}, "action": "route", "outbound": tag})
	}
	rules = append(rules, map[string]any{"source_ip_cidr": []string{"198.19.0.0/16", "fd57:4101:1::/48"}, "action": "reject"})
	config, err = json.Marshal(map[string]any{
		"log": map[string]any{"level": "error"},
		"inbounds": []map[string]any{{"type": "tun", "interface_name": "wa-tun", "stack": "gvisor", "auto_route": false, "mtu": 1400,
			"address": []string{"198.18.0.1/30", "fd57:4101::1/126"}}},
		"outbounds": outbounds, "route": map[string]any{"final": "bridge", "rules": rules},
	})
	return config, []byte(addrs.String()), err
}

// PrepareTunnel writes private, runtime-only files before the unprivileged bridge starts.
// Never print proxy credentials, including malformed YAML values.
func PrepareTunnel(path, dir string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var cfg struct {
		Network umConfig `yaml:"network"`
	}
	if yaml.Unmarshal(data, &cfg) != nil {
		return errors.New("cannot parse tunnel configuration")
	}
	c := Config(cfg.Network)
	config, addrs, err := c.tunnelPlan()
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, "router.json"), config, 0600); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, "sources"), addrs, 0600); err != nil {
		return err
	}
	fmt.Printf("%x\n", sha256.Sum256(config))
	return nil
}

func (c *Config) validateTunnel() error {
	config, _, err := c.tunnelPlan()
	if err != nil {
		return err
	}
	if os.Getenv("WA_TUNNEL_PLAN") != fmt.Sprintf("%x", sha256.Sum256(config)) {
		return errors.New("proxy_tunnel requires matching container routing setup, recreate the container")
	}
	iface, err := net.InterfaceByName("wa-tun")
	if err != nil || iface.Flags&net.FlagUp == 0 {
		return errors.New("wa-tun is unavailable")
	}
	return nil
}

func (c *Config) tunnelTransport(src tunnelSource) *http.Transport {
	dial := net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second, Control: src.bind}
	// Never send a WhatsApp DNS lookup to Docker's shared stub resolver.
	dns := dial
	dial.Resolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return dns.DialContext(ctx, network, net.JoinHostPort(c.TunnelDNS, "53"))
	}}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.DialContext = dial.DialContext
	return tr
}

func (c *Config) setLoginTunnel(client *whatsmeow.Client, purpose proxyPurpose, login, owner string) error {
	key := strings.TrimPrefix(login, "+")
	if key == "" {
		key = owner
	}
	src, ok := c.tunnelSources[key]
	if !ok {
		return errors.New("missing dedicated WhatsApp tunnel route for login or QR owner")
	}
	if purpose == proxyLogin {
		client.PrePairCallback = func(jid types.JID, _, _ string) bool {
			// A QR does not identify a phone until pairing. Never continue under a different route.
			return (login == "" || key == jid.User) && c.LoginProxies[jid.User] == c.LoginProxies[key]
		}
	}
	tr := c.tunnelTransport(src)
	client.SetPreLoginHTTPClient(&http.Client{Transport: tr})
	client.SetWebsocketHTTPClient(&http.Client{Transport: tr})
	client.SetMediaHTTPClient(&http.Client{Transport: tr})
	return nil
}
