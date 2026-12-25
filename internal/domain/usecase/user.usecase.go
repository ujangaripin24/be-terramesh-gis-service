package usecase

import (
	"be-terramesh-gis-service/internal/config"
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
	userRepo        repository.UserRepository
	broker          messagebroker.MessageBroker
	userEventsTopic string
}

// RegisterEventHandlers implements [UserUsecase].
func (u *userUsecase) RegisterEventHandlers(consumer *messagebroker.EventConsumer) {
	if consumer == nil {
		return
	}
	consumer.On(entity.EventUserRoleUpdated, func(ctx context.Context, evt messagebroker.EventEnvelope) error {
		var data entity.UserRoleUpdatedEventData
		if err := evt.DecodeData(&data); err != nil {
			return err
		}

		cleanID := strings.TrimSpace(data.ID)
		cleanRole := entity.UserRole(strings.ToUpper(strings.TrimSpace(data.Role)))
		if cleanID == "" || cleanRole == "" {
			return fmt.Errorf("payload USER_ROLE_UPDATED tidak lengkap (id=%q, role=%q)", cleanID, cleanRole)
		}

		updatedAt := data.UpdatedAt
		if updatedAt.IsZero() {
			updatedAt = time.Now().UTC()
		}

		if err := u.userRepo.SyncRoleFromEvent(ctx, cleanID, evt.EventType, cleanRole, updatedAt); err != nil {
			return err
		}

		log.Printf("[AUTH-CONSUMER] Role user tersinkronisasi ke tbl_auth (id=%s, role=%s)", cleanID, cleanRole)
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

func NewUserUsecase(
	userRepo repository.UserRepository,
	broker messagebroker.MessageBroker,
	kafkaCfg *config.KafkaConfig,
) UserUsecase {
	userEventsTopic := config.DefaultUserEventsTopic
	if kafkaCfg != nil && strings.TrimSpace(kafkaCfg.UserEventsTopic) != "" {
		userEventsTopic = strings.TrimSpace(kafkaCfg.UserEventsTopic)
	}
	return &userUsecase{
		userRepo:        userRepo,
		broker:          broker,
		userEventsTopic: userEventsTopic,
	}
}
