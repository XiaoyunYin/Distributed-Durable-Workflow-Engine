package j6

import (
	"strings"
	"testing"
)

func TestLane(t *testing.T) {
	for _, tc := range []struct {
		eventID string
		lane    int
	}{
		{"event-6", 0},
		{"event-5", 1},
		{"event-0", 2},
		{"event-7", 3},
		{"event-2", 4},
		{"event-1", 5},
		{"event-4", 6},
		{"event-3", 7},
		// The hash has its sign bit set. Unsigned modulo would give lane 1.
		{"00000000-0000-0000-0000-000000000000", 7},
	} {
		t.Run(tc.eventID, func(t *testing.T) {
			got, err := Lane(tc.eventID)
			if err != nil || got != tc.lane {
				t.Fatalf("Lane(%q) = %d, %v; want %d", tc.eventID, got, err, tc.lane)
			}
		})
	}
}

func TestCheckKafkaPartition(t *testing.T) {
	const eventID = "event-3"
	if err := CheckKafkaPartition(eventID, 7); err != nil {
		t.Fatal(err)
	}
	for _, partition := range []int{6, -1, 8} {
		err := CheckKafkaPartition(eventID, partition)
		if err == nil || !strings.Contains(err.Error(), eventID) {
			t.Errorf("partition %d: want mismatch naming %q, got %v", partition, eventID, err)
		}
	}
	if err := CheckKafkaPartition("", 0); err == nil {
		t.Fatal("missing event ID was accepted")
	}
}
