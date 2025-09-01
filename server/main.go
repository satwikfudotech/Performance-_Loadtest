package main

import (
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	pb "grpc-metrics/proto"

	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/disk"
	"github.com/shirou/gopsutil/v3/mem"
	gopsnet "github.com/shirou/gopsutil/v3/net"
	"google.golang.org/grpc"
)

type server struct {
	pb.UnimplementedMetricsServiceServer
}

type countersSnapshot struct {
	netBytesIn  uint64
	netBytesOut uint64

	diskReadBytes   uint64
	diskWriteBytes  uint64
	diskReadOps     uint64
	diskWriteOps    uint64
	diskReadTimeMs  uint64
	diskWriteTimeMs uint64

	// time of this snapshot
	at time.Time
}

// aggregate system-wide (all interfaces/disks)
func readSnapshot() (c countersSnapshot, err error) {
	// Network (aggregate = false means system-wide if len==1, but on Windows it can be per-nic.
	// We'll sum manually across NICs.)
	nics, err := gopsnet.IOCounters(true)
	if err != nil {
		return c, err
	}
	for _, n := range nics {
		c.netBytesIn += n.BytesRecv
		c.netBytesOut += n.BytesSent
	}

	// Disk: sum across devices
	ioMap, err := disk.IOCounters()
	if err != nil {
		return c, err
	}
	for _, d := range ioMap {
		c.diskReadBytes += d.ReadBytes
		c.diskWriteBytes += d.WriteBytes
		c.diskReadOps += d.ReadCount
		c.diskWriteOps += d.WriteCount
		// ReadTime/WriteTime are milliseconds spent doing I/O
		c.diskReadTimeMs += d.ReadTime
		c.diskWriteTimeMs += d.WriteTime
	}

	c.at = time.Now()
	return c, nil
}

func (s *server) StreamMetrics(stream pb.MetricsService_StreamMetricsServer) error {
	// Defaults
	interval := 5 * time.Second

	// Receive config updates from client
	cfgMu := &sync.Mutex{}
	ctx := stream.Context()
	updateInterval := func(sec int32) {
		cfgMu.Lock()
		defer cfgMu.Unlock()
		if sec <= 0 {
			sec = 5
		}
		interval = time.Duration(sec) * time.Second
	}

	// Receiver goroutine: accepts interval changes while stream is active
	recvDone := make(chan struct{})
	go func() {
		defer close(recvDone)
		for {
			req, err := stream.Recv()
			if err != nil {
				return // client closed or error -> stop
			}
			updateInterval(req.IntervalSeconds)
		}
	}()

	// Initialize previous snapshot for rate calculations
	prevSnap, err := readSnapshot()
	if err != nil {
		return err
	}

	// First CPU call to prime the sampler (many OSes compute deltas)
	_, _ = cpu.Percent(0, false)

	// Ticker loop
	for {
		// Check context (client disconnect)
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		cfgMu.Lock()
		curInterval := interval
		cfgMu.Unlock()

		timer := time.NewTimer(curInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-recvDone:
			// client receiver ended; still send until ctx is done?
			// We'll continue until ctx.Done; if you want to stop immediately, return here.
		case <-timer.C:
		}

		// Collect metrics
		// CPU: pass 0 to compute “since last call” on many platforms.
		cpuPercents, _ := cpu.Percent(0, false)
		cpuPct := 0.0
		if len(cpuPercents) > 0 {
			cpuPct = cpuPercents[0]
		}

		vm, _ := mem.VirtualMemory() // vm.UsedPercent

		curSnap, err := readSnapshot()
		if err != nil {
			return err
		}

		// dt in seconds
		dt := curSnap.at.Sub(prevSnap.at).Seconds()
		if dt <= 0 {
			dt = curInterval.Seconds()
		}

		// Network throughput (bytes/sec)
		netInRate := rateU64(prevSnap.netBytesIn, curSnap.netBytesIn, dt)
		netOutRate := rateU64(prevSnap.netBytesOut, curSnap.netBytesOut, dt)

		// Disk throughput (bytes/sec)
		diskReadBps := rateU64(prevSnap.diskReadBytes, curSnap.diskReadBytes, dt)
		diskWriteBps := rateU64(prevSnap.diskWriteBytes, curSnap.diskWriteBytes, dt)

		// Disk IOPS (ops/sec)
		diskReadIOPS := rateF64(float64(prevSnap.diskReadOps), float64(curSnap.diskReadOps), dt)
		diskWriteIOPS := rateF64(float64(prevSnap.diskWriteOps), float64(curSnap.diskWriteOps), dt)

		// Average latency (ms/op) over the interval
		readOpsDelta := deltaU64(prevSnap.diskReadOps, curSnap.diskReadOps)
		writeOpsDelta := deltaU64(prevSnap.diskWriteOps, curSnap.diskWriteOps)
		readTimeDeltaMs := deltaU64(prevSnap.diskReadTimeMs, curSnap.diskReadTimeMs)
		writeTimeDeltaMs := deltaU64(prevSnap.diskWriteTimeMs, curSnap.diskWriteTimeMs)

		var readAvgMs, writeAvgMs float64
		if readOpsDelta > 0 {
			readAvgMs = float64(readTimeDeltaMs) / float64(readOpsDelta)
		}
		if writeOpsDelta > 0 {
			writeAvgMs = float64(writeTimeDeltaMs) / float64(writeOpsDelta)
		}

		resp := &pb.MetricsResponse{
			Timestamp:             time.Now().Format(time.RFC3339),
			CpuPercent:            cpuPct,
			RamPercent:            vm.UsedPercent,
			NetInBytesPerSec:      netInRate,
			NetOutBytesPerSec:     netOutRate,
			DiskReadBytesPerSec:   diskReadBps,
			DiskWriteBytesPerSec:  diskWriteBps,
			DiskReadIops:          diskReadIOPS,
			DiskWriteIops:         diskWriteIOPS,
			DiskReadAvgLatencyMs:  readAvgMs,
			DiskWriteAvgLatencyMs: writeAvgMs,
		}

		if err := stream.Send(resp); err != nil {
			return err
		}

		// shift window
		prevSnap = curSnap
	}
}

func rateU64(prev, cur uint64, dt float64) uint64 {
	if cur < prev {
		return 0
	}
	return uint64(float64(cur-prev) / dt)
}

func deltaU64(prev, cur uint64) uint64 {
	if cur < prev {
		return 0
	}
	return cur - prev
}

func rateF64(prev, cur float64, dt float64) float64 {
	if cur < prev || dt <= 0 {
		return 0
	}
	return (cur - prev) / dt
}

func main() {
	log.SetFlags(0) // no automatic timestamp (you already send your own)

	l, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	s := grpc.NewServer()
	pb.RegisterMetricsServiceServer(s, &server{})

	fmt.Println("gRPC Metrics Server listening on :50051")
	if err := s.Serve(l); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
