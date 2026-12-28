package model

// OutboxEvent keeps retry and propagation metadata outside the wire payload.
type OutboxEvent struct {
	Event                   TripCompletedEvent
	Attempts                int
	TraceParent, TraceState string
}
