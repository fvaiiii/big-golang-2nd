package publisher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"scheduler/scheduler/internal/entity"
	"scheduler/scheduler/internal/port"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
)

type NATSJobPublisher struct {
	js  jetstream.JetStream
	log *zap.Logger
}

var _ port.JobPublisher = (*NATSJobPublisher)(nil)

func NewNATSJobPublisher(ctx context.Context, log *zap.Logger, natsURL string) (*NATSJobPublisher, error) {
	nc, err := nats.Connect(natsURL)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to NATS: %w", err)
	}

	newJS, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("failed to create jetstream context: %w", err)
	}

	streams := newJS.ListStreams(ctx)
	for stream := range streams.Info() {
		log.Info("Stream", zap.Any("name", stream.Config))
	}

	log.Info("Connected to NATS JetStream", zap.String("url", natsURL))

	return &NATSJobPublisher{
		js:  newJS,
		log: log,
	}, nil
}

func (p *NATSJobPublisher) Publish(ctx context.Context, job *entity.Job) error {
	dto := jobDTO{
		ID:             job.ID,
		Kind:           int(job.Kind),
		Status:         string(job.Status),
		LastFinishedAt: job.LastFinishedAt,
		Payload:        job.Payload,
	}

	if job.Interval != nil {
		durationStr := job.Interval.String()
		dto.Interval = &durationStr
	}

	// Convert once if present
	if job.Once != nil {
		dto.Once = job.Once
	}

	// Serialize job to JSON
	data, err := json.Marshal(dto)
	if err != nil {
		return fmt.Errorf("failed to marshal job: %w", err)
	}

	if job.Kind == entity.JobUndefined {
		return errors.New("undefined job kind")
	}

	// Construct subject based on job kind and status
	subject := p.subjectForJob(job)

	_, err = p.js.Publish(ctx, subject, data)
	if err != nil {
		p.log.Error("Failed to publish job",
			zap.String("job_id", job.ID),
			zap.String("subject", subject),
			zap.Error(err))
		return fmt.Errorf("failed to publish job to NATS: %w", err)
	}

	p.log.Info("Published job to NATS",
		zap.String("job_id", job.ID),
		zap.String("subject", subject))

	return nil
}

type jobDTO struct {
	ID             string  `json:"id"`
	Kind           int     `json:"kind"` // JobKind as int
	Status         string  `json:"status"`
	Interval       *string `json:"interval,omitempty"` // duration as string
	Once           *int64  `json:"once,omitempty"`
	LastFinishedAt int64   `json:"lastFinishedAt"`
	Payload        any     `json:"payload"`
}

func (p *NATSJobPublisher) subjectForJob(job *entity.Job) string {
	switch job.Kind {
	case entity.JobKindInterval:
		return fmt.Sprintf("JOBS.interval.%s", job.Status)
	case entity.JobKindOnce:
		return fmt.Sprintf("JOBS.once.%s", job.Status)
	}

	return ""
}
