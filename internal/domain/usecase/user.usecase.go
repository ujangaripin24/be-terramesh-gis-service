package usecase

import (
	"be-terramesh-gis-service/internal/domain/entity"
	"be-terramesh-gis-service/internal/domain/repository"
	"be-terramesh-gis-service/internal/shared"
	messagebroker "be-terramesh-gis-service/internal/shared/message-broker"
	"context"
	"fmt"
	"log"
	"strings"
	"time"
)

type UserUsecase interface {
	SyncActivatedUser(ctx context.Context, eventType string, data entity.UserActivatedEventData) error
	GetMyProfile(ctx context.Context, userUUID string) (*entity.User, error)
	RegisterEventHandlers(consumer *messagebroker.EventConsumer)
}

type userUsecase struct {
	userRepo repository.UserRepository
}

// RegisterEventHandlers implements [UserUsecase].
func (u *userUsecase) RegisterEventHandlers(consumer *messagebroker.EventConsumer) {
	if consumer == nil {
		return
	}
	consumer.On(entity.EventUserActivated, func(ctx context.Context, evt messagebroker.EventEnvelope) error {
		var data entity.UserActivatedEventData
		if err := evt.DecodeData(&data); err != nil {
			return err
		}

		if err := u.SyncActivatedUser(ctx, evt.EventType, data); err != nil {
			return err
		}

		log.Printf("[USER-CONSUMER] User tersinkronisasi ke tbl_users (id=%s, username=%s, role=%s)",
			data.ID, data.Username, data.Role)
		return nil
	})
}

func (u *userUsecase) SyncActivatedUser(ctx context.Context, eventType string, data entity.UserActivatedEventData) error {
	id := strings.TrimSpace(data.ID)
	username := strings.TrimSpace(data.Username)
	email := strings.ToLower(strings.TrimSpace(data.Email))
	role := strings.ToUpper(strings.TrimSpace(data.Role))
	provider := strings.ToUpper(strings.TrimSpace(data.Provider))

	if id == "" || username == "" || email == "" {
		return fmt.Errorf("payload event tidak lengkap (id=%q, username=%q, email=%q)", id, username, email)
	}
	if role == "" {
		role = "USER"
	}
	if provider == "" {
		provider = "MANUAL"
	}
	if eventType == "" {
		eventType = entity.EventUserActivated
	}

	createdAt := data.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	updatedAt := data.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = createdAt
	}

	user := &entity.User{
		ID:        id,
		EventType: eventType,
		Username:  username,
		Email:     email,
		Role:      role,
		Provider:  provider,
		IsActive:  data.IsActive,
		CreatedAt: createdAt.UTC(),
		UpdatedAt: updatedAt.UTC(),
	}

	return u.userRepo.UpsertFromEvent(ctx, user)
}

func (u *userUsecase) GetMyProfile(ctx context.Context, userUUID string) (*entity.User, error) {
	cleanID := strings.TrimSpace(userUUID)
	if cleanID == "" {
		return nil, shared.ErrMissingAuthToken
	}

	user, err := u.userRepo.FindByID(ctx, cleanID)
	if err != nil {
		return nil, err
	}

	if !user.IsActive {
		return nil, shared.ErrAccountInactive
	}

	return user, nil
}

func NewUserUsecase(userRepo repository.UserRepository) UserUsecase {
	return &userUsecase{userRepo: userRepo}
}
