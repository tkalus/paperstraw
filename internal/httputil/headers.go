package httputil

import (
	"net"
	"net/http"
	"strings"
)

func CloneHeader(h http.Header) map[string][]string {
	out := map[string][]string{}
	for k, vs := range h {
		out[k] = append([]string(nil), vs...)
	}

	return out
}

func StripHopByHop(headers map[string][]string) {
	remove := map[string]bool{
		"Connection":          true,
		"Keep-Alive":          true,
		"Proxy-Authenticate":  true,
		"Proxy-Authorization": true,
		"TE":                  true,
		"Trailer":             true,
		"Transfer-Encoding":   true,
		"Upgrade":             true,
	}

	for _, vs := range headers["Connection"] {
		for p := range strings.SplitSeq(vs, ",") {
			if name := strings.TrimSpace(p); name != "" {
				remove[http.CanonicalHeaderKey(name)] = true
			}
		}
	}

	for k := range remove {
		delete(headers, k)
	}
}

func RemoteIP(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}

	return host
}

func NormalizeHost(hostValue string) string {
	host, port, err := net.SplitHostPort(hostValue)
	if err == nil && (port == "80" || port == "443") {
		return strings.ToLower(host)
	}

	return strings.ToLower(hostValue)
}
