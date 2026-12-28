package schemaserve

import (
	"net"
	"net/http"
	"strings"
)

// GuardHost rejects foreign browser origins on a loopback listener even when
// their DNS records point to the listener. Only the configured name is trusted
// by name. Resolving a request's Host would let its owner decide.
func GuardHost(bound net.Addr, configured string, next http.Handler) http.Handler {
	tcp, ok := bound.(*net.TCPAddr)
	if !ok || !tcp.IP.IsLoopback() {
		return next
	}
	name, _, _ := net.SplitHostPort(configured)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = r.Host
		}
		if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
			host = host[1 : len(host)-1]
		}
		local := strings.EqualFold(host, "localhost") || strings.EqualFold(host, name) || net.ParseIP(host).IsLoopback()
		if host == "" || !local {
			http.Error(w, "unrecognized host for loopback listener", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}
