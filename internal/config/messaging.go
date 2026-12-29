package config

import (
	"errors"
	"fmt"
	"net"
	"strings"
)

func (c *Config) loadMessaging(required func(string) (string, error)) error {
	for name, dst := range map[string]*string{"GRPC_ADDR": &c.GRPCAddr, "PUSH_GRPC_ADDR": &c.PushGRPCAddr} {
		value, err := required(name)
		if err != nil {
			return err
		}
		if _, _, err = net.SplitHostPort(value); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		*dst = value
	}
	brokers, err := required("BROKER_BROKERS")
	if err != nil {
		return err
	}
	for _, broker := range strings.Split(brokers, ",") {
		broker = strings.TrimSpace(broker)
		if _, _, err = net.SplitHostPort(broker); err != nil {
			return fmt.Errorf("BROKER_BROKERS: %w", err)
		}
		c.BrokerBrokers = append(c.BrokerBrokers, broker)
	}
	for name, dst := range map[string]*string{"TRIP_EVENTS_TOPIC": &c.EventsTopic, "TRIP_COMMANDS_TOPIC": &c.CommandsTopic, "TRIP_COMMANDS_DLQ_TOPIC": &c.DLQTopic, "CONSUMER_GROUP": &c.ConsumerGroup} {
		if *dst, err = required(name); err != nil {
			return err
		}
	}
	if c.EventsTopic == c.CommandsTopic || c.EventsTopic == c.DLQTopic || c.CommandsTopic == c.DLQTopic {
		return errors.New("broker topics must be distinct")
	}
	return nil
}
