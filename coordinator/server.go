package coordinator

import (
	"log"
	"net"
	"net/rpc"
)

// Serve registers the coordinator's RPC methods and accepts connections on
// the given TCP address (e.g. ":1234"). Blocks until the listener fails, so
// callers run it in a goroutine. Each connection's calls are handled in their
// own goroutine by net/rpc, hence the mutex on shared state.
func (c *Coordinator) Serve(bindAddr string) error {
	server := rpc.NewServer()
	if err := server.Register(c); err != nil {
		return err
	}

	l, err := net.Listen("tcp", bindAddr)
	if err != nil {
		return err
	}
	log.Printf("coordinator listening on %s", bindAddr)

	server.Accept(l) // blocks, serving until l closes
	return nil
}
