package j6

import (
	"errors"
	"fmt"

	"github.com/segmentio/kafka-go"
)

// Lane returns the D6 lane for a task notice. The relay sends the event ID
// bytes as the Kafka key. Use its pinned balancer and J6's eight partitions.
func Lane(eventID string) (int, error) {
	if eventID == "" {
		return 0, errors.New("J6 task notice has no event ID")
	}
	balancer := kafka.Hash{}
	return balancer.Balance(kafka.Message{Key: []byte(eventID)}, 0, 1, 2, 3, 4, 5, 6, 7), nil
}

// CheckKafkaPartition compares the D6 lane with an independently witnessed
// broker partition. Call it for each Kafka task notice in the checked cut.
func CheckKafkaPartition(eventID string, partition int) error {
	lane, err := Lane(eventID)
	if err != nil {
		return err
	}
	if partition != lane {
		return fmt.Errorf("J6 task notice %q: witnessed Kafka partition %d, expected lane %d", eventID, partition, lane)
	}
	return nil
}
