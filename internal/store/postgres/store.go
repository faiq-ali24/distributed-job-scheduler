package postgres

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/faiq-ali24/distributed-job-scheduler/internal/job"
	"github.com/faiq-ali24/distributed-job-scheduler/internal/store/postgres/sqlcgen"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	queries *sqlcgen.Queries
}

func NewStore(storeDB *pgxpool.Pool) *Store {
	storeQueries := sqlcgen.New(storeDB)
	return &Store{
		queries: storeQueries,
	}
}

func (s *Store) AddJob(ctx context.Context, jobToAdd job.JobInput) (job.Job, error) {
	dbJob, err := s.queries.CreateJob(ctx, sqlcgen.CreateJobParams{
		Type:    string(jobToAdd.Type),
		Payload: jobToAdd.Payload,
		RunAt: pgtype.Timestamptz{
			Time:  jobToAdd.RunAt,
			Valid: true,
		},
	})

	if err != nil {
		return job.Job{}, err
	}

	return convertDBJob(dbJob), nil
}

func (s *Store) GetJob(ctx context.Context, id uuid.UUID) (job.Job, bool, error) {
	jobFound, err := s.queries.GetJob(ctx, id)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return job.Job{}, false, nil
		}
		return job.Job{}, false, err
	}

	return convertDBJob(jobFound), true, nil
}

func (s *Store) ClaimNextJob(ctx context.Context) (job.Job, bool, error) {
	jobFound, err := s.queries.ClaimNextJob(ctx)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return job.Job{}, false, nil
		}
		return job.Job{}, false, err
	}

	return convertDBJob(jobFound), true, nil
}

func (s *Store) CompleteJob(ctx context.Context, id uuid.UUID) error {
	updateCount, err := s.queries.CompleteJob(ctx, id)

	if err != nil {
		return err
	}

	if updateCount != 1 {
		return job.ErrTransitionRejected
	}
	return nil
}

func (s *Store) FailJob(ctx context.Context, id uuid.UUID) error {
	updateCount, err := s.queries.FailJob(ctx, id)

	if err != nil {
		return err
	}

	if updateCount != 1 {
		return job.ErrTransitionRejected
	}
	return nil
}

func convertDBJob(jobToConvert sqlcgen.Job) job.Job {
	return job.Job{
		ID:        jobToConvert.ID,
		Type:      job.JobType(jobToConvert.Type),
		Payload:   jobToConvert.Payload,
		Status:    job.Status(jobToConvert.Status),
		RunAt:     jobToConvert.RunAt.Time,
		Attempts:  int(jobToConvert.Attempts),
		CreatedAt: jobToConvert.CreatedAt.Time,
	}
}
