package cases

import (
	"context"
	"fmt"
	"scheduler/scheduler/internal/entity"
	"scheduler/scheduler/internal/port"
	"scheduler/scheduler/internal/port/repo"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

type SchedulerCase struct {
	jobsRepo  repo.Jobs                     // хранилище задач
	running   map[string]*entity.RunningJob // текущие выполняющиеся задачи
	publisher port.JobPublisher             // отправляет задачи воркерам
	interval  time.Duration                 // как часто проверять задачи
	mx        sync.Mutex                    // защита от гонок данных
	logger    *zap.Logger
}

func NewSchedulerCase(jobsRepo repo.Jobs, publisher port.JobPublisher, interval time.Duration, logger *zap.Logger) *SchedulerCase {
	return &SchedulerCase{
		jobsRepo:  jobsRepo,
		running:   make(map[string]*entity.RunningJob),
		publisher: publisher,
		interval:  interval,
		logger:    logger,
	}
}

func (r *SchedulerCase) Create(ctx context.Context, job *entity.Job) (string, error) {
	job.ID = uuid.NewString()

	return job.ID, r.jobsRepo.Create(ctx, job)
}

func (r *SchedulerCase) List(ctx context.Context) ([]*entity.Job, error) {
	return r.jobsRepo.List(ctx)
}

func (r *SchedulerCase) Read(ctx context.Context, jobID string) (*entity.Job, error) {
	return r.jobsRepo.Read(ctx, jobID)
}

func (r *SchedulerCase) Delete(ctx context.Context, jobID string) error {
	return r.jobsRepo.Delete(ctx, jobID)
}

func (r *SchedulerCase) Start(ctx context.Context) error {
	for {
		// ждем одно из двух событий
		select {
		case <-time.NewTicker(r.interval).C:
			if err := r.tick(ctx); err != nil {
				r.logger.Error("process tick", zap.Error(err))
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
func (r *SchedulerCase) tick(ctx context.Context) error {

	// we fetch all job
	r.mx.Lock()
	defer r.mx.Unlock()
	jobs, err := r.jobsRepo.List(ctx)
	if err != nil {
		return fmt.Errorf("list jobs: %w", err)
	}

	// we compare running and jobs from repo
	repoJobs := make(map[string]*entity.Job, len(jobs))
	for _, j := range jobs {
		repoJobs[j.ID] = j
	}

	// we delete from running jobs deleted from repo
	for jobID, j := range r.running {
		if _, ok := repoJobs[jobID]; ok {
			r.logger.Debug("stop deleted job")
			j.Cancel()
			delete(r.running, jobID)
		}
	}

	// we start new jobs that have to be started
	now := time.Now().UnixMilli()
	var updates []*entity.Job
	for jobID, j := range repoJobs {
		if _, ok := r.running[jobID]; ok {
			r.logger.Debug("skip already running job")
			continue
		}

		if j.Kind == entity.JobKindInterval {
			if now > j.Interval.Milliseconds()+j.LastFinishedAt {
				go r.runJob(ctx, j)
			}
		} else {
			if j.Once != nil {
				if j.LastFinishedAt == 0 && now > *j.Once {
					go r.runJob(ctx, j)
				}
			}
		}
		j.Status = entity.JobStatusQueued
		updates = append(updates, j)
	}

	// we put new jobs to running
	if err := r.jobsRepo.Upsert(ctx, updates); err != nil {
		return fmt.Errorf("upsert started jobs: %w", err)
	}
	return nil
}

func (r *SchedulerCase) runJob(ctx context.Context, j *entity.Job) {
	_, cancel := context.WithCancel(ctx)
	r.running[j.ID] = &entity.RunningJob{
		Job:    j,
		Cancel: cancel,
	}

	if r.publisher != nil {
		if err := r.publisher.Publish(ctx, j); err != nil {
			r.logger.Error("publish job", zap.Error(err))
		}
	}
}

func (r *SchedulerCase) HandleJobCompletion(ctx context.Context, jobID string, status string, finishedAt int64) error {
	// read the job from repository
	job, err := r.jobsRepo.Read(ctx, jobID)
	if err != nil {
		return fmt.Errorf("read job: %w", err)
	}

	// update job status and last finished time
	switch entity.JobStatus(status) {
	case entity.JobStatusCompleted:
		job.Status = entity.JobStatusCompleted
	case entity.JobStatusFailed:
		job.Status = entity.JobStatusFailed
	default:
		return fmt.Errorf("unknown jobStatus: %s", string(status))
	}

	job.LastFinishedAt = finishedAt

	// remove from running job
	r.mx.Lock()
	defer r.mx.Unlock()
	if runningJob, ok := r.running[jobID]; ok {
		runningJob.Cancel()
		delete(r.running, jobID)
	}

	// update job in repository
	if err := r.jobsRepo.Upsert(ctx, []*entity.Job{job}); err != nil {
		return fmt.Errorf("upsert job: %w", err)
	}

	r.logger.Info("Job completion handled",
		zap.String("job_id", jobID),
		zap.String("status", string(status)),
		zap.Int64("finishedAt", finishedAt),
	)

	return nil
}
