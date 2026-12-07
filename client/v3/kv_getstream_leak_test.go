// Copyright 2026 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clientv3

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
)

type fakeRangeStream struct {
	grpc.ClientStream
	ctx context.Context
}

func (s *fakeRangeStream) Recv() (*pb.RangeStreamResponse, error) {
	select {
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	default:
		return &pb.RangeStreamResponse{RangeResponse: &pb.RangeResponse{}}, nil
	}
}

type fakeStreamKV struct{ pb.KVClient }

func (fakeStreamKV) RangeStream(ctx context.Context, _ *pb.RangeRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[pb.RangeStreamResponse], error) {
	return &fakeRangeStream{ctx: ctx}, nil
}

// TestGetStreamGoroutineExitsWhenConsumerStops checks that cancelling ctx
// releases the GetStream goroutine even if the caller stopped reading.
func TestGetStreamGoroutineExitsWhenConsumerStops(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	k := &kv{remote: fakeStreamKV{}}
	ch, err := k.GetStream(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	<-ch // read once, then stop consuming
	time.Sleep(50 * time.Millisecond)
	cancel()
	time.Sleep(500 * time.Millisecond)
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	if strings.Contains(string(buf), "(*kv).GetStream.func1") {
		t.Fatal("GetStream goroutine is stuck sending on respCh after ctx was cancelled")
	}
}
