package main

import (
	"context"
	"encoding/binary"
	"net/http"
	"net/netip"
	"strconv"
	"time"
)

// NGINX overwrites these fields. They never participate in retry identity.
type peerSocket struct{ local, remote netip.AddrPort }

func readPeer(h http.Header, o owner) peerSocket {
	defer h.Del("X-Fifo-Local")
	defer h.Del("X-Fifo-Port")
	if !o.ip.Is4() || len(h.Values("X-Fifo-Local")) != 1 || len(h.Values("X-Fifo-Port")) != 1 {
		return peerSocket{}
	}
	local, err := netip.ParseAddrPort(h.Get("X-Fifo-Local"))
	port, e := strconv.ParseUint(h.Get("X-Fifo-Port"), 10, 16)
	if err != nil || e != nil || !local.Addr().Is4() || local.Port() == 0 || port == 0 {
		return peerSocket{}
	}
	return peerSocket{local, netip.AddrPortFrom(o.ip, uint16(port))}
}

// Without an explicit CLOSE_WAIT, rely on HTTP cancellation. In particular
// missing entries, unsupported platforms and read errors never evict a client.
var tcpSnapshot func() []byte

func (p peerSocket) closed() bool {
	return p.local.IsValid() && tcpSnapshot != nil && p.inCloseWait(tcpSnapshot())
}

func (p peerSocket) inCloseWait(table []byte) bool {
	// MIB_TCPTABLE contains a DWORD count followed by 20-byte MIB_TCPROWs.
	if len(table) < 4 {
		return false
	}
	count := binary.LittleEndian.Uint32(table)
	rows := table[4:]
	for ; count > 0 && len(rows) >= 20; count-- {
		row := rows[:20]
		rows = rows[20:]
		if binary.LittleEndian.Uint32(row) != 8 {
			continue
		}
		addr := func(b []byte) netip.AddrPort {
			return netip.AddrPortFrom(netip.AddrFrom4([4]byte(b[:4])), binary.BigEndian.Uint16(b[4:6]))
		}
		if addr(row[4:]) == p.local && addr(row[12:]) == p.remote {
			return true
		}
	}
	return false
}

func watchPeer(parent context.Context, p peerSocket, l limits) (context.Context, context.CancelFunc) {
	if !l.trustRealIP || l.peerCheck == 0 || !p.local.IsValid() || tcpSnapshot == nil {
		return parent, func() {}
	}
	ctx, cancel := context.WithCancel(parent)
	go func() {
		ticker := time.NewTicker(l.peerCheck)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if p.closed() {
					cancel()
					return
				}
			}
		}
	}()
	return ctx, cancel
}
