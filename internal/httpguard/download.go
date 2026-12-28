package httpguard

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
)

// CheckDownloadScheme requires HTTPS for downloads outside loopback.
// Call it on the initial address and every redirect.
func CheckDownloadScheme(location *url.URL) error {
	switch location.Scheme {
	case "https":
		return nil
	case "http":
		if loopback(location.Hostname()) {
			return nil
		}
		return errors.New("http is accepted only for a loopback host; use https")
	default:
		return fmt.Errorf("scheme %q is not https", location.Scheme)
	}
}

func loopback(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
