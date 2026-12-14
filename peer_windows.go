package main

import (
	"syscall"
	"unsafe"
)

func init() {
	get := syscall.NewLazyDLL("iphlpapi.dll").NewProc("GetTcpTable")
	if get.Find() != nil {
		return
	}
	tcpSnapshot = func() []byte {
		size := uint32(16384)
		for attempt := 0; attempt < 3 && size >= 4 && size <= 16<<20; attempt++ {
			buf := make([]byte, size)
			rc, _, _ := get.Call(uintptr(unsafe.Pointer(&buf[0])), uintptr(unsafe.Pointer(&size)), 0)
			if rc == 0 {
				return buf
			}
			if rc != uintptr(syscall.ERROR_INSUFFICIENT_BUFFER) {
				break
			}
		}
		return nil
	}
}
