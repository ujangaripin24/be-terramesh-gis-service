package entity

import "time"

type UserRole string

const (
	RoleSuperAdmin UserRole = "SUPERADMIN"
	RoleAdmin      UserRole = "ADMIN"
	RoleUser       UserRole = "USER"
	RoleGuest      UserRole = "GUEST"
)

const (
	EventUserRegistered    = "USER_REGISTERED"
	EventUserActivated     = "USER_ACTIVATED"
	EventUserDetailUpdated = "USER_DETAIL_UPDATED"
	EventUserRoleUpdated   = "USER_ROLE_UPDATED"
	SupportedSchemaVersion = 1
)

type User struct {
	ID        string
	EventType string
	Username  string
	Email     string
	Role      string
	Provider  string
	IsActive  bool
	CreatedAt time.Time
	UpdatedAt time.Time
}

// UserSnapshotEventData adalah payload snapshot identitas user yang dikirim oleh auth-service maupun user-service
// (USER_ACTIVATED, USER_ROLE_UPDATED, USER_DETAIL_UPDATED) untuk kebutuhan self-healing UPSERT.
type UserSnapshotEventData struct {
	ID        string    `json:"id"`
	Username  string    `json:"username"`
	Email     string    `json:"email"`
	Role      string    `json:"role"`
	Provider  string    `json:"provider"`
	IsActive  *bool     `json:"is_active,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type UserActivatedEventData = UserSnapshotEventData
type UserRoleUpdatedEventData = UserSnapshotEventData
type UserDetailUpdatedEventData = UserSnapshotEventData
