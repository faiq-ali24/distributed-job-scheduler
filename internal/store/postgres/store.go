package postgres

import (
	"context"
	"errors"
	"time"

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

func (s *Store) ClaimNextJob(ctx context.Context, leaseSeconds int64) (job.Job, bool, error) {
	jobFound, err := s.queries.ClaimNextJob(ctx, leaseSeconds)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return job.Job{}, false, nil
		}
		return job.Job{}, false, err
	}

	return convertDBJob(jobFound), true, nil
}

func (s *Store) RenewLeasedJob(ctx context.Context, id uuid.UUID, leaseToken uuid.UUID, leaseSeconds int64) error {
	updateCount, err := s.queries.RenewLeasedJob(ctx, sqlcgen.RenewLeasedJobParams{ID: id, LeaseToken: pgtype.UUID{Bytes: leaseToken, Valid: true}, LeaseSeconds: leaseSeconds})

	if err != nil {
		return err
	}

	if updateCount != 1 {
		return job.ErrRenewLeaseLost
	}
	return nil
}

func (s *Store) CompleteJob(ctx context.Context, id uuid.UUID, leaseToken uuid.UUID) error {
	updateCount, err := s.queries.CompleteJob(ctx, sqlcgen.CompleteJobParams{ID: id, LeaseToken: pgtype.UUID{Bytes: leaseToken, Valid: true}})

	if err != nil {
		return err
	}

	if updateCount != 1 {
		return job.ErrTransitionRejected
	}
	return nil
}

func (s *Store) FailJob(ctx context.Context, id uuid.UUID, leaseToken uuid.UUID) error {
	updateCount, err := s.queries.FailJob(ctx, sqlcgen.FailJobParams{ID: id, LeaseToken: pgtype.UUID{Bytes: leaseToken, Valid: true}})

	if err != nil {
		return err
	}

	if updateCount != 1 {
		return job.ErrTransitionRejected
	}
	return nil
}

func convertDBJob(jobToConvert sqlcgen.Job) job.Job {
	var jobLeaseToken uuid.UUID = uuid.Nil
	var jobLeaseExpiresAt time.Time = time.Time{}

	if jobToConvert.LeaseToken.Valid {
		jobLeaseToken = jobToConvert.LeaseToken.Bytes
	}

	if jobToConvert.LeaseExpiresAt.Valid {
		jobLeaseExpiresAt = jobToConvert.LeaseExpiresAt.Time
	}

	return job.Job{
		ID:             jobToConvert.ID,
		Type:           job.JobType(jobToConvert.Type),
		Payload:        jobToConvert.Payload,
		Status:         job.Status(jobToConvert.Status),
		RunAt:          jobToConvert.RunAt.Time,
		Attempts:       int(jobToConvert.Attempts),
		CreatedAt:      jobToConvert.CreatedAt.Time,
		LeaseToken:     jobLeaseToken,
		LeaseExpiresAt: jobLeaseExpiresAt,
	}
}
