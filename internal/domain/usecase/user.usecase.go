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
	SyncUserSnapshot(ctx context.Context, eventType string, data entity.UserSnapshotEventData) error
	GetMyProfile(ctx context.Context, userUUID string) (*entity.User, error)
	RegisterEventHandlers(consumer *messagebroker.EventConsumer)
}

type userUsecase struct {
	userRepo       repository.UserRepository
	broker         messagebroker.MessageBroker
	gisEventsTopic string
}

// RegisterEventHandlers menangani seluruh event siklus hidup user (USER_ACTIVATED, USER_ROLE_UPDATED, USER_DETAIL_UPDATED)
// menggunakan pola Self-Healing UPSERT (otomatis INSERT jika tabel masih kosong, atau UPDATE jika sudah ada).
func (u *userUsecase) RegisterEventHandlers(consumer *messagebroker.EventConsumer) {
	if consumer == nil {
		return
	}

	upsertHandler := func(ctx context.Context, evt messagebroker.EventEnvelope) error {
		var data entity.UserSnapshotEventData
		if err := evt.DecodeData(&data); err != nil {
			return err
		}

		if err := u.SyncUserSnapshot(ctx, evt.EventType, data); err != nil {
			return err
		}

		log.Printf("[GIS-CONSUMER] Event %s tersinkronisasi (UPSERT) ke tbl_users (id=%s, username=%s, role=%s)",
			evt.EventType, data.ID, data.Username, data.Role)
		return nil
	}

	consumer.On(entity.EventUserActivated, upsertHandler)
	consumer.On(entity.EventUserRoleUpdated, upsertHandler)
	consumer.On(entity.EventUserDetailUpdated, upsertHandler)
}

func (u *userUsecase) SyncUserSnapshot(ctx context.Context, eventType string, data entity.UserSnapshotEventData) error {
	id := strings.TrimSpace(data.ID)
	username := strings.TrimSpace(data.Username)
	email := strings.ToLower(strings.TrimSpace(data.Email))
	role := strings.ToUpper(strings.TrimSpace(data.Role))
	provider := strings.ToUpper(strings.TrimSpace(data.Provider))

	if id == "" {
		return fmt.Errorf("payload event %s tidak memiliki id user", eventType)
	}

	// Fallback aman jika menerima pesan format lama yang hanya membawa id + role tanpa username/email
	if (username == "" || email == "") && role != "" {
		updatedAt := data.UpdatedAt
		if updatedAt.IsZero() {
			updatedAt = time.Now().UTC()
		}
		return u.userRepo.SyncRoleFromEvent(ctx, id, eventType, entity.UserRole(role), updatedAt)
	}

	if username == "" || email == "" {
		return fmt.Errorf("payload event %s tidak lengkap (id=%q, username=%q, email=%q)", eventType, id, username, email)
	}

	if role == "" {
		role = string(entity.RoleUser)
	}
	if provider == "" {
		provider = "MANUAL"
	}
	if eventType == "" {
		eventType = entity.EventUserActivated
	}

	// Jika field is_active tidak dikirim pada pesan versi lama dari event update, default true karena hanya user aktif yang bisa update
	isActive := true
	if data.IsActive != nil {
		isActive = *data.IsActive
	}

	updatedAt := data.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}
	createdAt := data.CreatedAt
	if createdAt.IsZero() {
		createdAt = updatedAt
	}

	user := &entity.User{
		ID:        id,
		EventType: eventType,
		Username:  username,
		Email:     email,
		Role:      role,
		Provider:  provider,
		IsActive:  isActive,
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
	if !shared.IsValidUUID(cleanID) {
		return nil, shared.ErrInvalidAccessToken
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
	gisEventsTopic := config.DefaultGISEventsTopic
	if kafkaCfg != nil && strings.TrimSpace(kafkaCfg.GISEventsTopic) != "" {
		gisEventsTopic = strings.TrimSpace(kafkaCfg.GISEventsTopic)
	}
	return &userUsecase{
		userRepo:       userRepo,
		broker:         broker,
		gisEventsTopic: gisEventsTopic,
	}
}
