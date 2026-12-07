package server

import (
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/identity"
)

func TestAuthenticateAndAdminToken(t *testing.T) {
	for _, tc := range []struct {
		token, header string
		want          int
	}{{"secret", "", 401}, {"secret", "Bearer wrong", 401}, {"secret", "Bearer secret", 200}} {
		r := gin.New()
		r.Use(Authenticate(testStaticResolver{StaticToken: tc.token}))
		r.GET("/v1/models", func(c *gin.Context) {
			if identity.FromContext(c.Request.Context()).ConsumerID != "me" {
				t.Error("ownership")
			}
			c.Status(200)
		})
		req := httptest.NewRequest("GET", "/v1/models", nil)
		req.Header.Set("Authorization", tc.header)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != tc.want {
			t.Fatalf("Authenticate got %d want %d", w.Code, tc.want)
		}

		ar := gin.New()
		ar.Use(authenticateAdmin(tc.token))
		ar.GET("/admin/requests", func(c *gin.Context) { c.Status(200) })
		areq := httptest.NewRequest("GET", "/admin/requests", nil)
		areq.Header.Set("Authorization", tc.header)
		aw := httptest.NewRecorder()
		ar.ServeHTTP(aw, areq)
		if aw.Code != tc.want {
			t.Fatalf("authenticateAdmin got %d want %d", aw.Code, tc.want)
		}
	}
}
