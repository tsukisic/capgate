package identity

import (
	"github.com/gin-gonic/gin"
	"net/http/httptest"
	"testing"
)

func TestToken(t *testing.T) {
	for _, tc := range []struct {
		token, header string
		want          int
	}{{"", "", 200}, {"secret", "", 401}, {"secret", "Bearer wrong", 401}, {"secret", "Bearer secret", 200}} {
		r := gin.New()
		r.Use(Middleware(DefaultResolver{tc.token}))
		r.GET("/v1/models", func(c *gin.Context) {
			if From(c).ConsumerID != "me" {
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
