package main

import (
	"time"

	sdk "github.com/envoyproxy/envoy/source/extensions/dynamic_modules/sdk/go"
	_ "github.com/envoyproxy/envoy/source/extensions/dynamic_modules/sdk/go/abi"
	"github.com/envoyproxy/envoy/source/extensions/dynamic_modules/sdk/go/shared"
)

func init() {
	sdk.RegisterUdpListenerFilterConfigFactories(map[string]shared.UdpListenerFilterConfigFactory{
		"echo_datagram":    &echoDatagramConfigFactory{},
		"rewrite_datagram": &rewriteDatagramConfigFactory{},
		"load_shed_point":  &loadShedPointConfigFactory{},
		"session_log":      &sessionLogConfigFactory{},
	})
}

func main() {}

type sessionLogConfigFactory struct{}

func (*sessionLogConfigFactory) Create(handle shared.UdpListenerFilterConfigHandle,
	config []byte) (shared.UdpListenerFilterFactory, error) {
	host := string(config)
	start := shared.UdpListenerAccessLogRecord{
		LogType:       shared.UdpListenerAccessLogStart,
		LocalAddress:  host + ":443",
		RemoteAddress: host + ":12345",
		StartTime:     time.Unix(1700000000, 123000000),
	}
	if !handle.EmitAccessLog(start) {
		handle.Log(shared.LogLevelInfo, "UDP session access logging disabled")
		return &shared.EmptyUdpListenerFilterFactory{}, nil
	}
	return &sessionLogFactory{handle: handle, start: start, rejectedPeer: host + ":12346"}, nil
}

type sessionLogFactory struct {
	handle       shared.UdpListenerFilterConfigHandle
	start        shared.UdpListenerAccessLogRecord
	rejectedPeer string
}

func (f *sessionLogFactory) Create(worker shared.UdpListenerFilterHandle) shared.UdpListenerFilter {
	if worker.GetWorkerIndex() != 0 {
		return &shared.EmptyUdpListenerFilter{}
	}
	// Use the retained config handle from a goroutine after config creation has returned.
	done := make(chan struct{})
	go func() {
		defer close(done)
		record := f.start
		record.LogType = shared.UdpListenerAccessLogPeriodic
		record.Duration = 500 * time.Millisecond
		record.BytesReceived, record.BytesSent = 10, 20
		f.handle.EmitAccessLog(record)

		record.LogType = shared.UdpListenerAccessLogEnd
		record.Duration = 1500 * time.Millisecond
		record.BytesReceived, record.BytesSent = 30, 40
		record.ResponseCode, record.ResponseCodeDetails = 200, "complete"
		record.DynamicMetadata = map[string]any{"session": map[string]any{"id": "abc"}}
		f.handle.EmitAccessLog(record)

		// A separate session is rejected before admission.
		record = f.start
		record.LogType = shared.UdpListenerAccessLogEnd
		record.RemoteAddress = f.rejectedPeer
		record.ResponseCode, record.ResponseCodeDetails = 403, "denied"
		f.handle.EmitAccessLog(record)
	}()
	<-done
	return &shared.EmptyUdpListenerFilter{}
}

func (f *sessionLogFactory) OnDestroy() {
	f.handle.Log(shared.LogLevelInfo, "UDP session log accepted during destruction: %t",
		f.handle.EmitAccessLog(f.start))
}

type echoDatagramConfigFactory struct {
	shared.EmptyUdpListenerFilterConfigFactory
}

func (f *echoDatagramConfigFactory) Create(shared.UdpListenerFilterConfigHandle,
	[]byte) (shared.UdpListenerFilterFactory, error) {
	return &echoDatagramFactory{}, nil
}

type echoDatagramFactory struct {
	shared.EmptyUdpListenerFilterFactory
}

func (f *echoDatagramFactory) Create(handle shared.UdpListenerFilterHandle) shared.UdpListenerFilter {
	return &echoDatagramFilter{handle: handle}
}

type echoDatagramFilter struct {
	handle shared.UdpListenerFilterHandle
	shared.EmptyUdpListenerFilter
}

func (f *echoDatagramFilter) OnData() shared.UdpListenerFilterStatus {
	if f.handle.GetDatagramSize() == 0 {
		panic("expected a non-empty datagram")
	}

	chunks := f.handle.GetDatagramChunks()
	if len(chunks) == 0 {
		panic("expected at least one datagram chunk")
	}
	payload := make([]byte, 0, f.handle.GetDatagramSize())
	for _, chunk := range chunks {
		payload = append(payload, chunk.ToBytes()...)
	}
	if uint64(len(payload)) != f.handle.GetDatagramSize() {
		panic("chunk lengths do not add up to the datagram size")
	}

	peerAddress, peerPort, ok := f.handle.GetPeerAddress()
	peerAddressString := peerAddress.ToString()
	if !ok || peerAddressString == "" || peerPort == 0 {
		panic("expected a peer address")
	}
	if _, _, ok := f.handle.GetLocalAddress(); !ok {
		panic("expected a local address")
	}

	if !f.handle.SendDatagram(payload, peerAddressString, peerPort) {
		panic("failed to send datagram")
	}
	return shared.UdpListenerFilterStatusStop
}

// rewriteDatagram replaces the datagram payload and lets iteration continue, so udp_proxy forwards
// the rewritten bytes upstream.
type rewriteDatagramConfigFactory struct {
	shared.EmptyUdpListenerFilterConfigFactory
}

func (f *rewriteDatagramConfigFactory) Create(handle shared.UdpListenerFilterConfigHandle,
	_ []byte) (shared.UdpListenerFilterFactory, error) {
	return &rewriteDatagramFactory{}, nil
}

type rewriteDatagramFactory struct {
	shared.EmptyUdpListenerFilterFactory
}

func (f *rewriteDatagramFactory) Create(
	handle shared.UdpListenerFilterHandle,
) shared.UdpListenerFilter {
	return &rewriteDatagramFilter{handle: handle}
}

type rewriteDatagramFilter struct {
	handle shared.UdpListenerFilterHandle
	shared.EmptyUdpListenerFilter
}

func (f *rewriteDatagramFilter) OnData() shared.UdpListenerFilterStatus {
	if !f.handle.SetDatagramData([]byte("rewritten")) {
		panic("failed to set datagram data")
	}
	if f.handle.GetDatagramSize() != uint64(len("rewritten")) {
		panic("unexpected datagram size after rewrite")
	}

	return shared.UdpListenerFilterStatusContinue
}

// loadShedPointConfigFactory creates filters that drop a datagram when the load shed point named in
// the filter config sheds it.
type loadShedPointConfigFactory struct {
	shared.EmptyUdpListenerFilterConfigFactory
}

func (f *loadShedPointConfigFactory) Create(handle shared.UdpListenerFilterConfigHandle,
	config []byte) (shared.UdpListenerFilterFactory, error) {
	return &loadShedPointFactory{loadShedPoint: handle.GetLoadShedPoint(string(config))}, nil
}

type loadShedPointFactory struct {
	shared.EmptyUdpListenerFilterFactory
	loadShedPoint shared.LoadShedPoint
}

func (f *loadShedPointFactory) Create(shared.UdpListenerFilterHandle) shared.UdpListenerFilter {
	return &loadShedPointFilter{loadShedPoint: f.loadShedPoint}
}

type loadShedPointFilter struct {
	loadShedPoint shared.LoadShedPoint
	shared.EmptyUdpListenerFilter
}

func (f *loadShedPointFilter) OnData() shared.UdpListenerFilterStatus {
	if f.loadShedPoint != nil && f.loadShedPoint.ShouldShedLoad() {
		return shared.UdpListenerFilterStatusStop
	}
	return shared.UdpListenerFilterStatusContinue
}
