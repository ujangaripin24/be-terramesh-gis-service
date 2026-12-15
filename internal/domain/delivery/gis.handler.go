package delivery

import (
	"be-terramesh-gis-service/internal/shared"
	"be-terramesh-gis-service/internal/shared/interceptor"
	"net/http"

	"github.com/gin-gonic/gin"
)

type GisHandler struct {
	authMiddleware gin.HandlerFunc
}

func NewGisHandler(authMiddleware gin.HandlerFunc) *GisHandler {
	return &GisHandler{authMiddleware: authMiddleware}
}

func (h *GisHandler) RegisterRoutes(r *gin.Engine) {
	gisGroup := r.Group("/gis", h.authMiddleware)
	{
		gisGroup.GET("/useronly", interceptor.RequireRoles(interceptor.RoleUser), h.UserOnly)
		gisGroup.GET("/adminonly", interceptor.RequireRoles(interceptor.RoleAdmin), h.AdminOnly)
		gisGroup.GET("/superadminonly", interceptor.RequireRoles(interceptor.RoleSuperAdmin), h.SuperadminOnly)
		gisGroup.GET("/superandadmin", interceptor.RequireRoles(interceptor.RoleSuperAdmin, interceptor.RoleAdmin), h.AdminAndSuperadminOnly)
	}
}

func (h *GisHandler) SuperadminOnly(c *gin.Context) {
	shared.SuccessResponse(
		c,
		http.StatusOK,
		"[SERVICE-GIS] Superadmin only",
		gin.H{
			"user_id": interceptor.GetUserIDFromContext(c),
			"role":    interceptor.GetUserRoleFromContext(c),
		},
	)
}

func (h *GisHandler) AdminOnly(c *gin.Context) {
	shared.SuccessResponse(
		c,
		http.StatusOK,
		"[SERVICE-GIS] Admin only",
		gin.H{
			"user_id": interceptor.GetUserIDFromContext(c),
			"role":    interceptor.GetUserRoleFromContext(c),
		},
	)
}

func (h *GisHandler) AdminAndSuperadminOnly(c *gin.Context) {
	shared.SuccessResponse(
		c,
		http.StatusOK,
		"[SERVICE-GIS] Admin and superadmin only",
		gin.H{
			"user_id": interceptor.GetUserIDFromContext(c),
			"role":    interceptor.GetUserRoleFromContext(c),
		},
	)
}

func (h *GisHandler) UserOnly(c *gin.Context) {
	shared.SuccessResponse(
		c,
		http.StatusOK,
		"[SERVICE-GIS] User only",
		gin.H{
			"user_id": interceptor.GetUserIDFromContext(c),
			"role":    interceptor.GetUserRoleFromContext(c),
		},
	)
}
