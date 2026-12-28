//go:build integration

package kafka

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestLagBeforeAnyPoll(t *testing.T) {
	brokers := os.Getenv("BROKER_BROKERS")
	if brokers == "" {
		t.Skip("requires BROKER_BROKERS")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	opts := append(clientOptions(Config{Brokers: strings.Split(brokers, ",")}), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	topic := "lag-test-" + uuid.NewString()
	create := kmsg.NewPtrCreateTopicsRequest()
	create.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 2, ReplicationFactor: 1}}
	resp, err := create.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if err = kerr.ErrorForCode(resp.Topics[0].ErrorCode); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		del := kmsg.NewPtrDeleteTopicsRequest()
		del.TopicNames = []string{topic}
		del.Topics = []kmsg.DeleteTopicsRequestTopic{{Topic: &topic}}
		if _, err := del.RequestWith(cleanup, cl); err != nil {
			t.Error(err)
		}
	}()
	if err = cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Value: []byte("one")}, &kgo.Record{Topic: topic, Partition: 1, Value: []byte("two")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	lag, err := GroupLag(ctx, cl, topic, topic)
	if err != nil || lag != 2 {
		t.Fatalf("lag=%d want 2; err=%v", lag, err)
	}
}
