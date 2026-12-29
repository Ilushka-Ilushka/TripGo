package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

type lagBroker struct{ missingEnd bool }

func (b lagBroker) Request(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
	switch r := req.(type) {
	case *kmsg.MetadataRequest:
		parts := []kmsg.MetadataResponseTopicPartition{{Partition: 0}, {Partition: 3}}
		return &kmsg.MetadataResponse{Topics: []kmsg.MetadataResponseTopic{{Partitions: parts}}}, nil
	case *kmsg.OffsetFetchRequest:
		g := r.Groups[0]
		if g.Group != "group" || g.Topics[0].Topic != "commands" || len(g.Topics[0].Partitions) != 2 {
			return nil, errors.New("incorrect group query")
		}
		parts := []kmsg.OffsetFetchResponseGroupTopicPartition{{Partition: 0, Offset: 10}, {Partition: 3, Offset: -1}}
		topics := []kmsg.OffsetFetchResponseGroupTopic{{Topic: "commands", Partitions: parts}}
		return &kmsg.OffsetFetchResponse{Groups: []kmsg.OffsetFetchResponseGroup{{Group: g.Group, Topics: topics}}}, nil
	case *kmsg.ListOffsetsRequest:
		parts := []kmsg.ListOffsetsResponseTopicPartition{{Partition: 0, Offset: 3}, {Partition: 3, Offset: 40}}
		if r.Topics[0].Partitions[0].Timestamp == -1 {
			parts[0].Offset, parts[1].Offset = 12, 43
			if b.missingEnd {
				parts = parts[:1]
			}
		}
		return &kmsg.ListOffsetsResponse{Topics: []kmsg.ListOffsetsResponseTopic{{Topic: "commands", Partitions: parts}}}, nil
	default:
		return nil, errors.New("unexpected request")
	}
}

func TestGroupLagUsesCommittedAndRetainedOffsets(t *testing.T) {
	lag, err := GroupLag(t.Context(), lagBroker{}, "commands", "group")
	if err != nil || lag != 5 {
		t.Fatalf("lag=%d want 5: %v", lag, err)
	}
	_, err = GroupLag(t.Context(), lagBroker{missingEnd: true}, "commands", "group")
	if !errors.Is(err, errIncomplete) {
		t.Fatalf("expected incomplete snapshot, got %v", err)
	}
}
