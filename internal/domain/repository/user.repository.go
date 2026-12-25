package repository

import (
	"be-terramesh-gis-service/internal/domain/entity"
	"be-terramesh-gis-service/internal/shared"
	messagebroker "be-terramesh-gis-service/internal/shared/message-broker"
	"context"
	"database/sql"
	"errors"
	"time"
)

type UserRepository interface {
	UpsertFromEvent(ctx context.Context, user *entity.User) error
	FindByID(ctx context.Context, id string) (*entity.User, error)
	SyncRoleFromEvent(ctx context.Context, id, eventType string, role entity.UserRole, updatedAt time.Time) error
}

type postgresUserRepository struct {
	db *sql.DB
}

// SyncRoleFromEvent implements [UserRepository].
func (r *postgresUserRepository) SyncRoleFromEvent(ctx context.Context, id string, eventType string, role entity.UserRole, updatedAt time.Time) error {
	if r.db == nil {
		return shared.ErrDatabaseUnavailable
	}

	exec := messagebroker.ExtractDBTX(ctx, r.db)
	const query = `
		UPDATE tbl_users
		SET event_type = $2,
		    role       = $3,
		    updated_at = $4
		WHERE id = $1
		  AND updated_at <= $4
	`
	_, err := exec.ExecContext(ctx, query, id, eventType, role, updatedAt.UTC())
	if err != nil {
		return shared.NewInternalError("Gagal menyinkronkan perubahan role user ke tbl_users", err)
	}
	return nil
}

func (r *postgresUserRepository) UpsertFromEvent(ctx context.Context, user *entity.User) error {
	if r.db == nil {
		return shared.ErrDatabaseUnavailable
	}

	exec := messagebroker.ExtractDBTX(ctx, r.db)
	const query = `
		INSERT INTO tbl_users (
			id,
			event_type,
			username,
			email,
			role,
			provider,
			is_active,
			created_at,
			updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (id) DO UPDATE
		SET event_type = EXCLUDED.event_type,
		    username   = EXCLUDED.username,
		    email      = EXCLUDED.email,
		    role       = EXCLUDED.role,
		    provider   = EXCLUDED.provider,
		    is_active  = EXCLUDED.is_active,
		    updated_at = EXCLUDED.updated_at
		WHERE tbl_users.updated_at <= EXCLUDED.updated_at
	`

	_, err := exec.ExecContext(
		ctx,
		query,
		user.ID,
		user.EventType,
		user.Username,
		user.Email,
		user.Role,
		user.Provider,
		user.IsActive,
		user.CreatedAt.UTC(),
		user.UpdatedAt.UTC(),
	)
	if err != nil {
		return shared.NewInternalError("Gagal menyimpan sinkronisasi data user ke tbl_users", err)
	}

	return nil
}

func (r *postgresUserRepository) FindByID(ctx context.Context, id string) (*entity.User, error) {
	if r.db == nil {
		return nil, shared.ErrDatabaseUnavailable
	}

	exec := messagebroker.ExtractDBTX(ctx, r.db)
	const query = `
		SELECT id, event_type, username, email, role, provider, is_active, created_at, updated_at
		FROM tbl_users
		WHERE id = $1
		LIMIT 1
	`

	user := &entity.User{}
	err := exec.QueryRowContext(ctx, query, id).Scan(
		&user.ID,
		&user.EventType,
		&user.Username,
		&user.Email,
		&user.Role,
		&user.Provider,
		&user.IsActive,
		&user.CreatedAt,
		&user.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, shared.ErrUserNotFound
		}
		return nil, shared.NewInternalError("Gagal mengambil data user dari tbl_users", err)
	}

	return user, nil
}

func NewPostgresUserRepository(db *sql.DB) UserRepository {
	return &postgresUserRepository{db: db}
}
