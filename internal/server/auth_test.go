package server

import (
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/identity"
)

func TestToken(t *testing.T) {
	for _, tc := range []struct {
		token, header string
		want          int
	}{{"", "", 200}, {"secret", "", 401}, {"secret", "Bearer wrong", 401}, {"secret", "Bearer secret", 200}} {
		r := gin.New()
		r.Use(Authenticate(identity.DefaultResolver{StaticToken: tc.token}))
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
			t.Fatalf("got %d want %d", w.Code, tc.want)
		}
	}
}
