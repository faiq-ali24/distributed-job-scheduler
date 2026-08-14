package database

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

func CreateDBConnection(ctx context.Context, url string) (*pgxpool.Pool, error) {
	db, err := pgxpool.New(ctx, url)

	if err != nil {
		dbPoolError := fmt.Errorf("error database pool: %w", err)
		return nil, dbPoolError
	}

	err = db.Ping(ctx)

	if err != nil {
		db.Close()
		dbConnectionError := fmt.Errorf("error connecting to database: %w", err)
		return nil, dbConnectionError
	}

	return db, nil
}
