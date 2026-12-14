//go:build !linux || !amd64

package timing

func platformClock() tscClock { return tscClock{} }
