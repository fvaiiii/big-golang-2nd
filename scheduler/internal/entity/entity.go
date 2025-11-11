package entity

import (
	"context"
	"time"
)

type JobKind uint8

const (
	JobUndefined = iota
	JobKindInterval
	JobKindOnce
)

type JobStatus string

const (
	JobStatusQueued    JobStatus = "queued"
	JobStatusRunning   JobStatus = "running"
	JobStatusCompleted JobStatus = "completed"
	JobStatusFailed    JobStatus = "failed"
)

type Job struct {
	ID             string         `json:"id"`
	Kind           JobKind        `json:"kind,omitempty"`
	Interval       *time.Duration `json:"interval,omitempty"`
	Once           *int64         `json:"once,omitempty"`
	Status         JobStatus      `json:"status"`
	LastFinishedAt int64          `json:"lastFinishedAt"`
	Payload        any            `json:"payLoad"`
}

type RunningJob struct {
	*Job

	Cancel context.CancelFunc
}
