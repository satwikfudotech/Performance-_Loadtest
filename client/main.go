package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	pb "grpc-metrics/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	log.SetFlags(0)

	addr := flag.String("addr", "localhost:50051", "server address")
	interval := flag.Int("interval", 10, "metrics interval in seconds")
	flag.Parse()

	conn, err := grpc.Dial(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	client := pb.NewMetricsServiceClient(conn)
	stream, err := client.StreamMetrics(context.Background())
	if err != nil {
		log.Fatalf("StreamMetrics: %v", err)
	}

	// Send initial interval
	if err := stream.Send(&pb.MetricsRequest{IntervalSeconds: int32(*interval)}); err != nil {
		log.Fatalf("send req: %v", err)
	}

	// Example: change interval after 20 seconds (demonstration)
	go func() {
		time.Sleep(20 * time.Second)
		_ = stream.Send(&pb.MetricsRequest{IntervalSeconds: 2}) // now stream every 2s
	}()

	// Receive metrics forever
	for {
		resp, err := stream.Recv()
		if err != nil {
			log.Fatalf("recv: %v", err)
		}
		fmt.Printf(
			"Timestamp: [%s] 📊CPU: %5.2f%% | RAM: %5.2f%% | Net In/Out: %d/%d Bps | Disk R/W: %d/%d Bps | IOPS R/W: %.2f/%.2f | Lat(ms) R/W: %.2f/%.2f\n",
			resp.Timestamp,
			resp.CpuPercent, resp.RamPercent,
			resp.NetInBytesPerSec, resp.NetOutBytesPerSec,
			resp.DiskReadBytesPerSec, resp.DiskWriteBytesPerSec,
			resp.DiskReadIops, resp.DiskWriteIops,
			resp.DiskReadAvgLatencyMs, resp.DiskWriteAvgLatencyMs,
		)
	}
}
