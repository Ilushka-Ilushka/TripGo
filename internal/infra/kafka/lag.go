package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var errIncomplete = errors.New("incomplete Kafka group lag snapshot")

// GroupLag asks for every partition, not just those assigned to this process.
// A new group consumes from the earliest retained offset, not necessarily zero.
func GroupLag(ctx context.Context, client kmsg.Requestor, topic, group string) (int64, error) {
	req := kmsg.NewPtrMetadataRequest()
	req.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	metadata, err := req.RequestWith(ctx, client)
	if err != nil {
		return 0, err
	}
	if len(metadata.Topics) != 1 || len(metadata.Topics[0].Partitions) == 0 {
		return 0, errIncomplete
	}
	t := metadata.Topics[0]
	if err = kerr.ErrorForCode(t.ErrorCode); err != nil {
		return 0, err
	}
	ids := make([]int32, 0, len(t.Partitions))
	for _, part := range t.Partitions {
		if err = kerr.ErrorForCode(part.ErrorCode); err != nil {
			return 0, err
		}
		ids = append(ids, part.Partition)
	}
	committed, err := groupOffsets(ctx, client, topic, group, ids)
	if err != nil {
		return 0, err
	}
	starts, err := listOffsets(ctx, client, topic, ids, -2)
	if err != nil {
		return 0, err
	}
	ends, err := listOffsets(ctx, client, topic, ids, -1)
	if err != nil {
		return 0, err
	}
	var lag int64
	for _, id := range ids {
		start, hasStart := starts[id]
		end, hasEnd := ends[id]
		next, hasNext := committed[id]
		if !hasStart || !hasEnd || !hasNext {
			return 0, errIncomplete
		}
		lag += max(0, end-max(start, next))
	}
	return lag, nil
}

func groupOffsets(ctx context.Context, client kmsg.Requestor, topic, group string, ids []int32) (map[int32]int64, error) {
	req := kmsg.NewPtrOffsetFetchRequest()
	g := kmsg.NewOffsetFetchRequestGroup()
	g.Group = group
	g.Topics = []kmsg.OffsetFetchRequestGroupTopic{{Topic: topic, Partitions: ids}}
	req.Groups = []kmsg.OffsetFetchRequestGroup{g}
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		return nil, err
	}
	if len(resp.Groups) != 1 {
		return nil, errIncomplete
	}
	if err = kerr.ErrorForCode(resp.Groups[0].ErrorCode); err != nil {
		return nil, err
	}
	offsets := make(map[int32]int64, len(ids))
	for _, t := range resp.Groups[0].Topics {
		for _, p := range t.Partitions {
			if err = kerr.ErrorForCode(p.ErrorCode); err != nil {
				return nil, err
			}
			offsets[p.Partition] = p.Offset
		}
	}
	return offsets, nil
}

func listOffsets(ctx context.Context, client kmsg.Requestor, topic string, ids []int32, timestamp int64) (map[int32]int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	t := kmsg.ListOffsetsRequestTopic{Topic: topic, Partitions: make([]kmsg.ListOffsetsRequestTopicPartition, 0, len(ids))}
	for _, id := range ids {
		p := kmsg.NewListOffsetsRequestTopicPartition()
		p.Partition, p.Timestamp = id, timestamp
		t.Partitions = append(t.Partitions, p)
	}
	req.Topics = []kmsg.ListOffsetsRequestTopic{t}
	resp, err := req.RequestWith(ctx, client)
	if err != nil {
		return nil, err
	}
	offsets := make(map[int32]int64, len(ids))
	for _, result := range resp.Topics {
		for _, p := range result.Partitions {
			if err = kerr.ErrorForCode(p.ErrorCode); err != nil {
				return nil, err
			}
			if p.Offset < 0 {
				return nil, errIncomplete
			}
			offsets[p.Partition] = p.Offset
		}
	}
	return offsets, nil
}
