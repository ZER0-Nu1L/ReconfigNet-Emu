package server

import (
	"net"

	ocsv1 "github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/gen/ocsv1"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/agent"
	"github.com/ZER0-Nu1L/ReconfigNet-Emu/agent/go/internal/config"
	"github.com/openconfig/gnmi/proto/gnmi"
	"google.golang.org/grpc"
)

func NewGRPC(
	ocsAgent *agent.Agent,
	capability config.CapabilityProfile,
	options ...grpc.ServerOption,
) *grpc.Server {
	server := grpc.NewServer(options...)
	gnmi.RegisterGNMIServer(server, &gnmiServer{
		agent: ocsAgent, capability: capability,
	})
	ocsv1.RegisterOcsOperationsServer(server, &operationsServer{agent: ocsAgent})
	return server
}

func Listen(address string) (net.Listener, error) {
	return net.Listen("tcp", address)
}
