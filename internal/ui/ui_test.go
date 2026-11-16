package ui

import (
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
)

func TestPanel(t *testing.T) {
	dist := fstest.MapFS{
		"index.html":     {Data: []byte("<html>panel</html>")},
		"assets/app.js":  {Data: []byte("console.log('panel')")},
		"assets/app.css": {Data: []byte("body {}")},
	}
	for _, tc := range []struct{ path, contentType, body string }{
		{"/ui", "text/html", "<html>panel</html>"},
		{"/ui/", "text/html", "<html>panel</html>"},
		{"/ui/any/deep/path", "text/html", "<html>panel</html>"},
		{"/ui/assets/app.js", "javascript", "console.log('panel')"},
		{"/ui/assets/app.css", "text/css", "body {}"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			w := httptest.NewRecorder()
			newHandler(dist).ServeHTTP(w, httptest.NewRequest("GET", tc.path, nil))
			if w.Code != 200 || !strings.Contains(w.Header().Get("Content-Type"), tc.contentType) || w.Body.String() != tc.body {
				t.Fatalf("status=%d headers=%v body=%s", w.Code, w.Header(), w.Body.String())
			}
		})
	}
}

func TestUnbuiltPanel(t *testing.T) {
	for _, path := range []string{"/ui", "/ui/assets/app.js", "/ui/any/deep/path"} {
		w := httptest.NewRecorder()
		newHandler(fstest.MapFS{".gitkeep": {}}).ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 503 || !strings.Contains(w.Body.String(), "npm run build") {
			t.Fatalf("%s: status=%d body=%s", path, w.Code, w.Body.String())
		}
	}
}
